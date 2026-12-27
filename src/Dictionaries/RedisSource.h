#pragma once


#include <Core/ExternalResultDescription.h>
#include <Processors/ISource.h>
#include <Storages/RedisCommon.h>


namespace DB
{
    class RedisSource final : public ISource
    {
    public:
        /// For the `simple` storage type: the values of the keys are read with `MGET`.
        RedisSource(
            RedisConnectionPtr connection_,
            RedisKeys keys_,
            SharedHeader sample_block,
            size_t max_block_size);

        /// For the `hash_map` storage type: the values of the fields of every hash are read with `HMGET`.
        RedisSource(
            RedisConnectionPtr connection_,
            RedisHashMapKeys hash_map_keys_,
            SharedHeader sample_block,
            size_t max_block_size);

        ~RedisSource() override;

        String getName() const override { return "Redis"; }

    private:
        Chunk generate() override;

        RedisConnectionPtr connection;
        /// One of them is used, depending on the storage type.
        RedisKeys keys;
        RedisHashMapKeys hash_map_keys;
        RedisStorageType storage_type;
        const size_t max_block_size;
        ExternalResultDescription description;
        size_t cursor = 0;
        bool all_read = false;
    };

}

