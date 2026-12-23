#pragma once

#include <Common/Kerberos/GSSReplayCache.h>

#include <limits>
#include <memory>

namespace DB::Kerberos
{

/// In-memory replay caches for tests. Their start time is the earliest time, so that the fixed authenticator times of
/// the tests are not refused as stamped before the start.
class TemporaryReplayCache
{
public:
    TemporaryReplayCache() : cache(fresh()) {}

    /// The cache made at construction.
    std::shared_ptr<GSSReplayCache> get() const { return cache; }

    /// A new cache, which knows no authenticator.
    static std::shared_ptr<GSSReplayCache> fresh()
    {
        return std::make_shared<GSSReplayCache>(Time{std::numeric_limits<Int64>::min(), 0});
    }

private:
    std::shared_ptr<GSSReplayCache> cache;
};

}
