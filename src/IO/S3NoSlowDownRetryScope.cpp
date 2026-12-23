#include <IO/S3NoSlowDownRetryScope.h>

#include <base/defines.h>

namespace DB
{

thread_local bool no_slow_down_retry = false;

S3NoSlowDownRetryScope::S3NoSlowDownRetryScope()
{
    chassert(!no_slow_down_retry);
    no_slow_down_retry = true;
}

S3NoSlowDownRetryScope::~S3NoSlowDownRetryScope()
{
    no_slow_down_retry = false;
}

bool S3NoSlowDownRetryScope::isActive()
{
    return no_slow_down_retry;
}

}
