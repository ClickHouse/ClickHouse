#pragma once

#include <Common/Kerberos/GSSReplayCache.h>

#include <atomic>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <system_error>

#include <fmt/format.h>
#include <stdlib.h>

namespace DB::Kerberos
{

/// `file2` replay caches in a new temporary directory, which is removed with the object. For tests.
class TemporaryReplayCache
{
public:
    TemporaryReplayCache()
    {
        String pattern = (std::filesystem::temp_directory_path() / "kerberos_replay_cache_test_XXXXXX").string();
        if (!::mkdtemp(pattern.data()))
            throw std::runtime_error("Cannot create a temporary directory");
        directory = pattern;
        cache = fresh();
    }

    ~TemporaryReplayCache()
    {
        std::error_code ignored;
        std::filesystem::remove_all(directory, ignored);
    }

    TemporaryReplayCache(const TemporaryReplayCache &) = delete;
    TemporaryReplayCache & operator=(const TemporaryReplayCache &) = delete;

    /// The cache made at construction.
    std::shared_ptr<GSSReplayCache> get() const { return cache; }

    /// A cache in a new file of the directory, which knows no authenticator.
    std::shared_ptr<GSSReplayCache> fresh()
    {
        return std::make_shared<GSSReplayCache>((directory / fmt::format("cache_{}.rcache2", files++)).string());
    }

    const std::filesystem::path & getDirectory() const { return directory; }

private:
    std::filesystem::path directory;
    std::atomic<size_t> files = 0;
    std::shared_ptr<GSSReplayCache> cache;
};

}
