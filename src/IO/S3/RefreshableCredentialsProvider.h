#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/types.h>
#include <Common/Logger.h>

#include <aws/core/auth/AWSCredentialsProvider.h>

#include <functional>
#include <mutex>
#include <optional>

namespace DB::S3
{

struct ExpiringCredentials
{
    Aws::Auth::AWSCredentials credentials;
    std::optional<Int64> expires_at_ms;
};

class RefreshableCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    using FetchCredentials = std::function<std::optional<ExpiringCredentials>()>;

    static constexpr Int64 MIN_REFRESH_INTERVAL_MS = 10'000;

    RefreshableCredentialsProvider(ExpiringCredentials initial, UInt64 expiration_window_seconds, FetchCredentials fetch_credentials_);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

    void refresh();

private:
    bool shouldRefresh() const;
    void refreshLocked();

    const Int64 expiration_window_ms;
    const FetchCredentials fetch_credentials;
    const LoggerPtr log;

    std::mutex mutex;
    ExpiringCredentials current;
    Int64 last_refresh_attempt_ms = 0;
    bool need_refresh = false;
};

}

#endif
