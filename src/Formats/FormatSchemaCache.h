#pragma once

#include <Core/UUID.h>
#include <base/types.h>
#include <Common/Logger.h>
#include <Common/SharedMutex.h>

#include <filesystem>
#include <functional>

namespace DB
{

/// Results of the schema queries of `format_schema_source = 'query'`, stored as files in the `__cache__`
/// subdirectory of `format_schema_path`. Lookups, inserts and clears of one cache are ordered by its mutex.
class FormatSchemaCache
{
public:
    inline static const String DIRECTORY_NAME = "__cache__";

    explicit FormatSchemaCache(const String & format_schema_path);

    /// Returns the cached result of `query` for `user`, or the result of `load`, which is then cached.
    /// `load` runs without the lock.
    String getOrSet(const String & query, const UUID & user, const std::function<String()> & load);

    /// Removes every file of the cache directory.
    void clear();

    /// A hex sample of the first bytes of `hashing_content`, then a hash of `key_salt` and `hashing_content`.
    static String getFileName(const String & hashing_content, const String & extension, const String & key_salt = "");

private:
    void store(const std::filesystem::path & file, const String & content);

    const std::filesystem::path directory;
    SharedMutex mutex;
    const LoggerPtr log;
};

}
