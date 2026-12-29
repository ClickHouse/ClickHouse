#include <IO/S3/RefreshableCredentialsProvider.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB::S3
{

RefreshableCredentialsProvider::RefreshableCredentialsProvider(Aws::Auth::AWSCredentials initial, FetchCredentials fetch_credentials_)
    : fetch_credentials(std::move(fetch_credentials_))
    , log(getLogger("RefreshableCredentialsProvider"))
    , current(std::move(initial))
{
}

Aws::Auth::AWSCredentials RefreshableCredentialsProvider::GetAWSCredentials()
{
    std::lock_guard lock(mutex);
    if (need_refresh)
    {
        try
        {
            refreshLocked();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to refresh S3 credentials, will use the current ones");
        }
    }
    return current;
}

void RefreshableCredentialsProvider::SetNeedRefresh()
{
    std::lock_guard lock(mutex);
    need_refresh = true;
}

void RefreshableCredentialsProvider::refresh()
{
    std::lock_guard lock(mutex);
    refreshLocked();
}

void RefreshableCredentialsProvider::refreshLocked()
{
    auto fetched = fetch_credentials();
    if (!fetched)
    {
        LOG_WARNING(log, "The catalog returned no S3 credentials, will use the current ones");
        return;
    }

    current = std::move(*fetched);
    need_refresh = false;
    LOG_DEBUG(log, "Refreshed S3 credentials");
}

}

#endif
