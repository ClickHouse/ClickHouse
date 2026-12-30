#include <IO/S3/RefreshableCredentialsProvider.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <chrono>

namespace DB::S3
{

namespace
{

Int64 nowMilliseconds()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

}

RefreshableCredentialsProvider::RefreshableCredentialsProvider(
    ExpiringCredentials initial, UInt64 expiration_window_seconds, FetchCredentials fetch_credentials_)
    : expiration_window_ms(static_cast<Int64>(expiration_window_seconds) * 1000)
    , fetch_credentials(std::move(fetch_credentials_))
    , log(getLogger("RefreshableCredentialsProvider"))
    , current(std::move(initial))
{
}

Aws::Auth::AWSCredentials RefreshableCredentialsProvider::GetAWSCredentials()
{
    std::lock_guard lock(mutex);
    if (shouldRefresh())
    {
        try
        {
            refreshLocked();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to refresh S3 credentials ahead of their expiration, will use the current ones");
        }
    }
    return current.credentials;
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

bool RefreshableCredentialsProvider::shouldRefresh() const
{
    if (need_refresh)
        return true;
    if (!current.expires_at_ms)
        return false;

    const Int64 now = nowMilliseconds();
    return now >= *current.expires_at_ms - expiration_window_ms && now - last_refresh_attempt_ms >= MIN_REFRESH_INTERVAL_MS;
}

void RefreshableCredentialsProvider::refreshLocked()
{
    last_refresh_attempt_ms = nowMilliseconds();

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
