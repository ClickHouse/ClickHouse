#pragma once

#include <Common/SecretString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>
#include <base/BorrowedObjectPool.h>
#include <Core/Names.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/RedisClient.h>
#include <Storages/StorageFactory.h>

namespace DB
{
static constexpr size_t REDIS_MAX_BLOCK_SIZE = DEFAULT_BLOCK_SIZE;
static constexpr size_t REDIS_LOCK_ACQUIRE_TIMEOUT_MS = 5000;

enum class RedisStorageType : uint8_t
{
    SIMPLE,
    HASH_MAP,
};


/// storage type to Redis key type
String storageTypeToKeyType(RedisStorageType type);

RedisStorageType parseStorageType(const String & storage_type_str);
String serializeStorageType(RedisStorageType storage_type);

struct RedisConfiguration
{
    String host;
    uint32_t port{};
    uint32_t db_index{};
    SecretString password;
    RedisStorageType storage_type{};
    uint32_t pool_size{};
};

static uint32_t DEFAULT_REDIS_DB_INDEX = 0;
static uint32_t DEFAULT_REDIS_POOL_SIZE = 16;

using RedisCommand = RedisClient::Command;
using RedisReply = RedisClient::Reply;

/// Keys, or keys and values, as they are stored in Redis.
using RedisKeys = VectorWithMemoryTracking<String>;
/// For the `hash_map` storage type: the key of a hash followed by its fields, which are the arguments of `HMGET`.
using RedisHashMapKeys = VectorWithMemoryTracking<RedisKeys>;

/// A slot of the pool is empty until a connection is established for it.
using RedisClientPtr = std::unique_ptr<RedisClient::Connection>;
using RedisPool = BorrowedObjectPool<RedisClientPtr>;
using RedisPoolPtr = std::shared_ptr<RedisPool>;

/// Redis scan iterator
using RedisIterator = int64_t;

struct RedisConnection
{
    RedisConnection(RedisPoolPtr pool_, RedisClientPtr client_);
    ~RedisConnection();

    RedisPoolPtr pool;
    RedisClientPtr client;
};

using RedisConnectionPtr = std::unique_ptr<RedisConnection>;

RedisConnectionPtr getRedisConnection(RedisPoolPtr pool, const RedisConfiguration & configuration);

/// Gets the fields of every hash with `HKEYS`.
///    eg: keys -> [key1, key2] and get [[key1, field1, field2], [key2, field1, field2]]
RedisHashMapKeys getRedisHashMapKeys(const RedisConnectionPtr & connection, const RedisKeys & keys);

}
