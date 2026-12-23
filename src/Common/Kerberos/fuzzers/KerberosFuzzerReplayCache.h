#pragma once

#include <Common/Kerberos/GSSReplayCache.h>

#include <limits>
#include <memory>

namespace DB::Kerberos::Fuzzing
{

/// A new in-memory replay cache for every input, so that the result does not depend on earlier inputs. Its start time
/// is the earliest time, so that no authenticator time is refused as stamped before the start.
inline std::shared_ptr<GSSReplayCache> makeEmptyReplayCache()
{
    return std::make_shared<GSSReplayCache>(Time{std::numeric_limits<Int64>::min(), 0});
}

}
