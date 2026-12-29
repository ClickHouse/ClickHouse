#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Common/Logger.h>

#include <aws/core/auth/AWSCredentialsProvider.h>

#include <functional>
#include <mutex>
#include <optional>

namespace DB::S3
{

class RefreshableCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    using FetchCredentials = std::function<std::optional<Aws::Auth::AWSCredentials>()>;

    RefreshableCredentialsProvider(Aws::Auth::AWSCredentials initial, FetchCredentials fetch_credentials_);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

    void refresh();

private:
    void refreshLocked();

    const FetchCredentials fetch_credentials;
    const LoggerPtr log;

    std::mutex mutex;
    Aws::Auth::AWSCredentials current;
    bool need_refresh = false;
};

}

#endif
