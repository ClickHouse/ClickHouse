#pragma once

#include <Common/Kerberos/GSSReplayCache.h>

#include <limits>
#include <memory>

namespace DB::Kerberos::Fuzzing
{

/// A new replay cache for every input. Its start time is the earliest, so no authenticator is refused as stamped before it.
inline std::shared_ptr<GSSReplayCache> makeEmptyReplayCache()
{
    return std::make_shared<GSSReplayCache>(Time{std::numeric_limits<Int64>::min(), 0});
}

}
