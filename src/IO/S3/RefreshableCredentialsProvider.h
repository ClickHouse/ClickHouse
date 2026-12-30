#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/defines.h>
#include <Common/SecretString.h>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>

#include <atomic>
#include <functional>
#include <mutex>
#include <optional>

namespace DB::S3
{

/// Credentials from a source that can give new ones, such as a data lake catalog that vends temporary credentials.
/// They are used until S3 rejects them: then `S3::Client` calls `SetNeedRefresh`, and the next request gets new ones.
template <typename Credentials>
class RefreshableCredentials
{
public:
    /// New credentials, or `std::nullopt` if the source has none. May throw.
    using FetchFunction = std::function<std::optional<Credentials>()>;

    RefreshableCredentials(Credentials initial_credentials, FetchFunction fetch_)
        : fetch(std::move(fetch_)), credentials(std::move(initial_credentials))
    {
    }

    /// Fetches after `setNeedRefresh`. If the source has no new credentials, the current ones stay. Exceptions of the source propagate.
    Credentials get();

    /// The current credentials, without a fetch. `std::nullopt` from `setNeedRefresh` until a fetch ends:
    /// the credentials were rejected, and the getter does not wait for the fetch.
    std::optional<Credentials> getCached() const
    {
        if (need_refresh)
            return std::nullopt;
        std::lock_guard lock(mutex);
        return credentials;
    }

    /// The credentials that are being fetched now are not marked: a request could not have used them yet.
    void setNeedRefresh() { need_refresh = true; }

private:
    const FetchFunction fetch;
    std::atomic<bool> need_refresh = false;

    /// Held across a fetch, so concurrent requests wait for it.
    mutable std::mutex mutex;
    Credentials credentials TSA_GUARDED_BY(mutex);
};

/// The keys that sign the requests.
class RefreshableCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    using FetchFunction = RefreshableCredentials<Aws::Auth::AWSCredentials>::FetchFunction;

    RefreshableCredentialsProvider(Aws::Auth::AWSCredentials initial_credentials, FetchFunction fetch)
        : credentials(std::move(initial_credentials), std::move(fetch))
    {
    }

    Aws::Auth::AWSCredentials GetAWSCredentials() override { return credentials.get(); }
    void SetNeedRefresh() override { credentials.setNeedRefresh(); }

private:
    RefreshableCredentials<Aws::Auth::AWSCredentials> credentials;
};

/// An OAuth token for GCS. It has no keys, so the requests are not signed: `PocoHTTPClient` sends the token in the
/// `Authorization` header (see `PocoHTTPClientConfiguration::gcs_token_provider`).
class GCSTokenCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    using FetchFunction = RefreshableCredentials<SecretString>::FetchFunction;

    GCSTokenCredentialsProvider(SecretString initial_token, FetchFunction fetch) : token(std::move(initial_token), std::move(fetch)) {}

    Aws::Auth::AWSCredentials GetAWSCredentials() override { return {}; }
    void SetNeedRefresh() override { token.setNeedRefresh(); }

    SecretString getToken();

    /// The current token for the identity of the cache keys, see `RefreshableCredentials::getCached`.
    std::optional<SecretString> getCachedToken() const { return token.getCached(); }

private:
    RefreshableCredentials<SecretString> token;
};

}

#endif
