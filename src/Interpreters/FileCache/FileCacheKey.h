#pragma once
#include <Core/Types.h>
#include <fmt/format.h>

namespace DB
{

struct FileCacheKey
{
    using KeyHash = UInt128;
    KeyHash key;

    [[nodiscard]] std::string toString() const;

    FileCacheKey() = default;

    static FileCacheKey random();
    static FileCacheKey fromPath(const std::string & path);
    /// The key of an object of an object storage. The cache can be shared with other object storages, which can have an object
    /// with the same path, so `storage_hash` (see `getObjectStorageHash`) is a part of the key. `content_token` identifies
    /// the content of an object that can be rewritten without removing it from the cache.
    static FileCacheKey fromObject(const std::string & storage_hash, const std::string & path, const std::string & content_token = {});
    static FileCacheKey fromKey(const UInt128 & key);
    static constexpr size_t KEY_STRING_SIZE = 32;
    static FileCacheKey fromKeyString(const std::string & key_str);

    bool operator==(const FileCacheKey & other) const { return key == other.key; }
    bool operator<(const FileCacheKey & other) const { return key < other.key; }

private:
    explicit FileCacheKey(const UInt128 & key_);
};

using FileCacheKeyAndOffset = std::pair<FileCacheKey, size_t>;
struct FileCacheKeyAndOffsetHash
{
    std::size_t operator()(const FileCacheKeyAndOffset & key) const
    {
        return std::hash<UInt128>()(key.first.key) ^ std::hash<UInt64>()(key.second);
    }
};

}

namespace std
{
template <>
struct hash<DB::FileCacheKey>
{
    std::size_t operator()(const DB::FileCacheKey & k) const { return hash<UInt128>()(k.key); }
};

}

template <>
struct fmt::formatter<DB::FileCacheKey> : fmt::formatter<std::string>
{
    template <typename FormatCtx>
    auto format(const DB::FileCacheKey & key, FormatCtx & ctx) const
    {
        return fmt::formatter<std::string>::format(key.toString(), ctx);
    }
};
