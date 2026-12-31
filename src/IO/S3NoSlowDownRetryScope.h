#pragma once

namespace DB
{

/// Inside the scope, S3 requests of the current thread are not retried by `Client` when the storage answers with a throttling error (`SlowDown`).
class S3NoSlowDownRetryScope
{
public:
    S3NoSlowDownRetryScope();
    ~S3NoSlowDownRetryScope();

    S3NoSlowDownRetryScope(const S3NoSlowDownRetryScope &) = delete;
    S3NoSlowDownRetryScope & operator=(const S3NoSlowDownRetryScope &) = delete;

    static bool isActive();
};

}
