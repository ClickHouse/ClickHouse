#include <IO/S3NoRetryScope.h>

#include <base/defines.h>

namespace DB
{

thread_local bool no_retry = false;

S3NoRetryScope::S3NoRetryScope()
{
    chassert(!no_retry);
    no_retry = true;
}

S3NoRetryScope::~S3NoRetryScope()
{
    no_retry = false;
}

bool S3NoRetryScope::isActive()
{
    return no_retry;
}

}
