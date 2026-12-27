#include <Dictionaries/RedisDictionarySource.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionaryStructure.h>

#include <Columns/IColumn.h>
#include <Interpreters/Context.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/RemoteHostFilter.h>

#include <IO/WriteHelpers.h>

#include <Dictionaries/RedisSource.h>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int UNSUPPORTED_METHOD;
        extern const int INVALID_CONFIG_PARAMETER;
        extern const int LOGICAL_ERROR;
    }

    void registerDictionarySourceRedis(DictionarySourceFactory & factory);
    void registerDictionarySourceRedis(DictionarySourceFactory & factory)
    {
        auto create_table_source = [=](const String & /*name*/,
                                    const DictionaryStructure & dict_struct,
                                    const Poco::Util::AbstractConfiguration & config,
                                    const String & config_prefix,
                                    Block & sample_block,
                                    ContextPtr global_context,
                                    const std::string & /* default_database */,
                                    bool /* created_from_ddl */) -> DictionarySourcePtr {
            auto redis_config_prefix = config_prefix + ".redis";

            auto host = config.getString(redis_config_prefix + ".host");
            auto port = config.getUInt(redis_config_prefix + ".port");
            global_context->getRemoteHostFilter().checkHostAndPort(host, toString(port));

            RedisConfiguration configuration =
            {
                .host = host,
                .port = static_cast<UInt16>(port),
                .db_index = config.getUInt(redis_config_prefix + ".db_index", DEFAULT_REDIS_DB_INDEX),
                .password = SecretString(config.getString(redis_config_prefix + ".password", "")),
                .storage_type = parseStorageType(config.getString(redis_config_prefix + ".storage_type", "")),
                .pool_size = config.getUInt(redis_config_prefix + ".pool_size", DEFAULT_REDIS_POOL_SIZE),
            };

            return std::make_unique<RedisDictionarySource>(dict_struct, configuration, std::make_shared<const Block>(std::move(sample_block)));
        };

        factory.registerSource("redis", create_table_source, SecretArgumentsSpec{.secret_keys = {"password"}}, Documentation{
            .description = R"DOCS_MD(
# Redis dictionary source

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(REDIS(
    host 'localhost'
    port 6379
    storage_type 'simple'
    db_index 0
))
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
    <redis>
        <host>localhost</host>
        <port>6379</port>
        <storage_type>simple</storage_type>
        <db_index>0</db_index>
    </redis>
</source>
```

</Tab>
</Tabs>
<br/>

Setting fields:

| Setting | Description |
|---------|-------------|
| `host` | The Redis host. |
| `port` | The port on the Redis server. |
| `storage_type` | The structure of the internal Redis storage used to work with keys. `simple` uses a flat key-value map and supports simple-key layouts as well as single-column complex-key layouts (such as `complex_key_cache` and `complex_key_direct`). `hash_map` uses a Redis hash and is required for composite complex keys; it expects exactly two key columns. Key columns must be of native integer (`Int8` to `Int64`, `UInt8` to `UInt64`) or `String` type; wide integers such as `Int256` are not supported. Ranged layouts are unsupported. Default value is `simple`. Optional. |
| `db_index` | The specific numeric index of Redis logical database. Default value is `0`. Optional. |
)DOCS_MD",
            .syntax = "SOURCE(REDIS(host 'host' port 6379 storage_type 'simple' db_index 0))",
            .related = {}});
    }

    RedisDictionarySource::RedisDictionarySource(
        const DictionaryStructure & dict_struct_,
        const RedisConfiguration & configuration_,
        SharedHeader sample_block_)
        : dict_struct{dict_struct_}
        , configuration(configuration_)
        , pool(std::make_shared<RedisPool>(configuration.pool_size))
        , sample_block{std::move(sample_block_)}
    {
        if (dict_struct.attributes.size() != 1)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                "Invalid number of non key columns for Redis source: {}, expected 1",
                dict_struct.attributes.size());

        /// The source returns the key and one value. There is nothing in Redis to fill the columns of a range from,
        /// and `RedisSource` relies on the block having only the key columns and the value.
        if (dict_struct.range_min || dict_struct.range_max)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                "Redis source does not support dictionaries with a range ('range_min' and 'range_max')");

        if (configuration.storage_type == RedisStorageType::HASH_MAP)
        {
            if (!dict_struct.key)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "Redis source with storage type \'hash_map\' must have key");

            if (dict_struct.key->size() != 2)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "Redis source with storage type \'hash_map\' requires 2 keys");
            // suppose key[0] is primary key, key[1] is secondary key

            for (const auto & key : *dict_struct.key)
                if (!isNativeInteger(key.type) && !isString(key.type))
                    throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                        "Redis source supports only native integer or string key, but key '{}' of type {} given",
                        key.name,
                        key.type->getName());
        }
        else if (dict_struct.key)
        {
            /// Complex-key layouts (e.g. 'complex_key_cache', 'complex_key_direct') load keys via loadKeys.
            /// 'simple' storage is a flat Redis key-value map, so it can only encode a single key column.
            /// Composite keys have no canonical mapping to a single Redis key - use 'hash_map' storage for them.
            if (dict_struct.key->size() != 1)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "Redis source with storage type 'simple' supports only a single key column, but {} were given; "
                    "use storage type 'hash_map' for composite keys",
                    dict_struct.key->size());

            const auto & key = dict_struct.key->front();
            if (!isNativeInteger(key.type) && !isString(key.type))
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "Redis source supports only native integer or string key, but key '{}' of type {} given",
                    key.name,
                    key.type->getName());
        }
    }

    RedisDictionarySource::RedisDictionarySource(const RedisDictionarySource & other)
        : RedisDictionarySource(other.dict_struct, other.configuration, other.sample_block)
    {
    }

    RedisDictionarySource::~RedisDictionarySource() = default;

    BlockIO RedisDictionarySource::loadAll()
    {
        BlockIO io;
        auto connection = getRedisConnection(pool, configuration);

        RedisCommand command_for_keys("KEYS");
        command_for_keys.add("*");

        RedisReply all_keys = connection->client->execute(command_for_keys);

        /// Get only keys for specified storage type.
        RedisKeys keys;
        auto key_type = storageTypeToKeyType(configuration.storage_type);
        for (auto & key : all_keys.getArray())
        {
            RedisCommand command_for_type("TYPE");
            command_for_type.add(key.getBulkString());

            if (key_type == connection->client->execute(command_for_type).getSimpleString())
                keys.push_back(std::move(key.getBulkString()));
        }

        if (configuration.storage_type == RedisStorageType::HASH_MAP)
        {
            auto hash_map_keys = getRedisHashMapKeys(connection, keys);
            io.pipeline = QueryPipeline(std::make_shared<RedisSource>(
                std::move(connection), std::move(hash_map_keys), sample_block, REDIS_MAX_BLOCK_SIZE));
            return io;
        }

        io.pipeline = QueryPipeline(std::make_shared<RedisSource>(
            std::move(connection), std::move(keys), sample_block, REDIS_MAX_BLOCK_SIZE));
        return io;
    }

    BlockIO RedisDictionarySource::loadIds(const VectorWithMemoryTracking<UInt64> & ids)
    {
        auto connection = getRedisConnection(pool, configuration);

        if (configuration.storage_type == RedisStorageType::HASH_MAP)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Cannot use loadIds with 'hash_map' storage type");

        if (!dict_struct.id)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'id' is required for selective loading");

        RedisKeys keys;

        for (UInt64 id : ids)
            keys.push_back(DB::toString(id));

        BlockIO io;
        io.pipeline = QueryPipeline(std::make_shared<RedisSource>(
            std::move(connection), std::move(keys), sample_block, REDIS_MAX_BLOCK_SIZE));
        return io;
    }

    BlockIO RedisDictionarySource::loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows)
    {
        auto connection = getRedisConnection(pool, configuration);

        if (key_columns.size() != dict_struct.key->size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The size of key_columns does not equal to the size of dictionary key");

        const auto serialize_key = [&](RedisKeys & out, size_t column, size_t row)
        {
            const auto & type = dict_struct.key->at(column).type;
            if (isNativeInt(type))
                out.push_back(DB::toString(key_columns[column]->getInt(row)));
            else if (isNativeUInt(type))
                out.push_back(DB::toString(key_columns[column]->getUInt(row)));
            else if (isString(type))
                out.push_back((*key_columns[column])[row].safeGet<String>());
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of key in Redis dictionary");
        };

        if (configuration.storage_type == RedisStorageType::SIMPLE && key_columns.size() != 1)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Expected exactly one key column for 'simple' storage type");

        BlockIO io;
        if (configuration.storage_type == RedisStorageType::SIMPLE)
        {
            /// 'simple' storage is read with MGET, which expects a flat list of keys (one per row).
            RedisKeys keys;
            for (auto row : requested_rows)
                serialize_key(keys, 0, row);

            io.pipeline = QueryPipeline(std::make_shared<RedisSource>(
                std::move(connection), std::move(keys), sample_block, REDIS_MAX_BLOCK_SIZE));
        }
        else
        {
            /// 'hash_map' storage is read with HMGET, which expects the key of a hash and its field per row.
            RedisHashMapKeys keys;
            for (auto row : requested_rows)
            {
                RedisKeys key;
                for (size_t i = 0; i < key_columns.size(); ++i)
                    serialize_key(key, i, row);
                keys.push_back(std::move(key));
            }

            io.pipeline = QueryPipeline(std::make_shared<RedisSource>(
                std::move(connection), std::move(keys), sample_block, REDIS_MAX_BLOCK_SIZE));
        }
        return io;
    }

    String RedisDictionarySource::toString() const
    {
        return "Redis: " + configuration.host + ':' + DB::toString(configuration.port);
    }

}
