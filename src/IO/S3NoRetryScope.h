#pragma once

namespace DB
{

/// Inside the scope, S3 requests of the current thread are not retried by `Client`, neither by the SDK nor by `doRequestWithRetryNetworkErrors`,
/// and use the configured timeouts instead of the shortened first-attempt ones.
class S3NoRetryScope
{
public:
    S3NoRetryScope();
    ~S3NoRetryScope();

    S3NoRetryScope(const S3NoRetryScope &) = delete;
    S3NoRetryScope & operator=(const S3NoRetryScope &) = delete;

    static bool isActive();
};

}
