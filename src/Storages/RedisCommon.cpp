#include <Storages/RedisCommon.h>
#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/parseAddress.h>
#include <Interpreters/evaluateConstantExpression.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INTERNAL_REDIS_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int INVALID_REDIS_STORAGE_TYPE;
}

RedisConnection::RedisConnection(RedisPoolPtr pool_, RedisClientPtr client_)
    : pool(std::move(pool_)), client(std::move(client_))
{
}

RedisConnection::~RedisConnection()
{
    /// A connection where a command failed in the middle of its reply cannot be used again:
    /// the slot is returned empty, and its next user connects again.
    if (client && !client->isUsable())
        client.reset();

    pool->returnObject(std::move(client));
}

String storageTypeToKeyType(RedisStorageType type)
{
    switch (type)
    {
        case RedisStorageType::SIMPLE:
            return "string";
        case RedisStorageType::HASH_MAP:
            return "hash";
    }

    UNREACHABLE();
}

String serializeStorageType(RedisStorageType storage_type)
{
    switch (storage_type)
    {
        case RedisStorageType::SIMPLE:
            return "simple";
        case RedisStorageType::HASH_MAP:
            return "hash_map";
    }
}

RedisStorageType parseStorageType(const String & storage_type_str)
{
    if (storage_type_str == "hash_map")
        return RedisStorageType::HASH_MAP;
    if (!storage_type_str.empty() && storage_type_str != "simple")
        throw Exception(ErrorCodes::INVALID_REDIS_STORAGE_TYPE, "Unknown storage type {} for Redis dictionary", storage_type_str);

    return RedisStorageType::SIMPLE;
}

RedisConnectionPtr getRedisConnection(RedisPoolPtr pool, const RedisConfiguration & configuration)
{
    RedisClientPtr client;
    bool ok = pool->tryBorrowObject(client,
        [] { return RedisClientPtr(); },
        REDIS_LOCK_ACQUIRE_TIMEOUT_MS);

    if (!ok)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                        "Could not get connection from pool, timeout exceeded {} seconds",
                        REDIS_LOCK_ACQUIRE_TIMEOUT_MS);

    /// The slot is empty, or the server has closed the connection while it was idle.
    if (!client || !client->isReusable())
    {
        try
        {
            client.reset();

            /// Resolve the host through the DNS cache.
            client = std::make_unique<RedisClient::Connection>(
                DNSResolver::instance().resolveAddress(configuration.host, static_cast<UInt16>(configuration.port)),
                RedisClient::ConnectionSettings{});

            if (!configuration.password.empty())
            {
                RedisCommand command("AUTH");
                command.add(configuration.password);
                const RedisReply reply = client->execute(command);
                if (reply.getSimpleString() != "OK")
                    throw Exception(ErrorCodes::INTERNAL_REDIS_ERROR,
                                    "Authentication failed with reason {}", reply.getSimpleString());
            }

            if (configuration.db_index != 0)
            {
                RedisCommand command("SELECT");
                command.add(std::to_string(configuration.db_index));
                const RedisReply reply = client->execute(command);
                if (reply.getSimpleString() != "OK")
                    throw Exception(ErrorCodes::INTERNAL_REDIS_ERROR,
                                    "Selecting database with index {} failed with reason {}",
                                    configuration.db_index, reply.getSimpleString());
            }
        }
        catch (...)
        {
            /// The slot is returned empty: a connection that is not authenticated or has another database selected
            /// must not be used.
            client.reset();
            pool->returnObject(std::move(client));
            throw;
        }
    }

    return std::make_unique<RedisConnection>(pool, std::move(client));
}


RedisHashMapKeys getRedisHashMapKeys(const RedisConnectionPtr & connection, const RedisKeys & keys)
{
    RedisHashMapKeys hkeys;
    for (const auto & key : keys)
    {
        RedisCommand command_for_secondary_keys("HKEYS");
        command_for_secondary_keys.add(key);

        RedisReply reply = connection->client->execute(command_for_secondary_keys);
        auto & secondary_keys = reply.getArray();
        if (secondary_keys.empty())
            continue;

        RedisKeys primary_with_secondary;
        primary_with_secondary.push_back(key);
        for (auto & secondary_key : secondary_keys)
        {
            primary_with_secondary.push_back(std::move(secondary_key.getBulkString()));
            /// Do not store more than max_block_size values for one request.
            if (primary_with_secondary.size() == REDIS_MAX_BLOCK_SIZE + 1)
            {
                hkeys.push_back(std::move(primary_with_secondary));
                primary_with_secondary.clear();
                primary_with_secondary.push_back(key);
            }
        }

        if (primary_with_secondary.size() > 1)
            hkeys.push_back(std::move(primary_with_secondary));
    }

    return hkeys;
}

}
