#pragma once

#include <Common/Kerberos/GSSReplayCache.h>

#include <cstdlib>
#include <filesystem>
#include <memory>

#include <fcntl.h>
#include <unistd.h>

namespace DB::Kerberos::Fuzzing
{

/// A `file2` replay cache in a temporary directory made once per process, emptied on every call, so that every input
/// starts with an empty cache and the result does not depend on earlier inputs. A real file, because `record` syncs its
/// directory.
inline std::shared_ptr<GSSReplayCache> makeEmptyReplayCache()
{
    static const String path = []
    {
        String pattern = (std::filesystem::temp_directory_path() / "kerberos_fuzzer_replay_cache_XXXXXX").string();
        if (!::mkdtemp(pattern.data()))
            abort();
        return pattern + "/cache.rcache2";
    }();
    const int fd = ::open(path.c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC, 0600);
    if (fd < 0 || 0 != ::close(fd))
        abort();
    return std::make_shared<GSSReplayCache>(path);
}

}
