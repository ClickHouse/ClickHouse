#pragma once

#include <Common/Kerberos/GSSReplayCache.h>

#include <limits>
#include <memory>

namespace DB::Kerberos
{

/// In-memory replay caches for tests, with the earliest start time so that fixed authenticator times are accepted.
class TemporaryReplayCache
{
public:
    TemporaryReplayCache() : cache(fresh()) {}

    /// The cache made at construction.
    [[nodiscard]] std::shared_ptr<GSSReplayCache> get() const { return cache; }

    /// A new cache, which knows no authenticator.
    static std::shared_ptr<GSSReplayCache> fresh()
    {
        return std::make_shared<GSSReplayCache>(Time{std::numeric_limits<Int64>::min(), 0});
    }

private:
    std::shared_ptr<GSSReplayCache> cache;
};

}
