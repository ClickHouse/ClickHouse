#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/types.h>
#include <Common/Logger.h>
#include <Common/MultiVersion.h>
#include <Common/SecretString.h>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <optional>

namespace DB::S3
{

/// An OAuth token for GCS.
struct GCSToken
{
    SecretString token;
    /// `max` if unknown.
    std::chrono::system_clock::time_point expiration = std::chrono::system_clock::time_point::max();
};

/// Temporary credentials from a source that can give new ones, such as a data lake catalog that vends credentials.
/// They are replaced:
/// - ahead of their expiration, if it is known: one request fetches new ones, and the others keep using the current ones, which
///   are still valid. If the fetch fails, that request uses them too;
/// - after the expiration, or after `setNeedRefresh`, which `S3::Client` calls when S3 rejects the credentials: the requests wait
///   for the new ones, and fail if there are none.
/// Failed fetches back off. Cancellation, timeout and memory limit errors are not failures of the source: they propagate as they are
/// and change nothing.
template <typename Credentials>
class RefreshableCredentials
{
public:
    /// New credentials, or `std::nullopt` if the source has none. May throw. The current credentials again are a success too,
    /// because the source may cache them.
    using FetchFunction = std::function<std::optional<Credentials>()>;
    /// For the expiration.
    using Clock = std::function<std::chrono::system_clock::time_point()>;
    /// For the intervals between fetches.
    using MonotonicClock = std::function<std::chrono::steady_clock::time_point()>;

    /// Limits the fetches ahead of the expiration if the source gives credentials that expire soon. Also, a rejection that comes
    /// so soon after the credentials were replaced is about the previous ones.
    static constexpr std::chrono::seconds MIN_FETCH_INTERVAL{10};

    /// `initial_credentials` are used as they are; nothing is fetched at construction.
    RefreshableCredentials(
        Credentials initial_credentials,
        FetchFunction fetch_,
        Clock clock_ = [] { return std::chrono::system_clock::now(); },
        MonotonicClock monotonic_clock_ = [] { return std::chrono::steady_clock::now(); });

    Credentials get();

    /// The credentials that are being fetched now are not marked: a request could not have used them yet.
    void setNeedRefresh();

private:
    using TimePoint = std::chrono::system_clock::time_point;
    using MonotonicTimePoint = std::chrono::steady_clock::time_point;

    /// Why a fetch failed, without credential values.
    struct Failure
    {
        int code;
        String message;
    };

    /// One version of the credentials. Only `rejected` changes after the version is published.
    struct State
    {
        State(Credentials credentials_, TimePoint refresh_at_) : credentials(std::move(credentials_)), refresh_at(refresh_at_) {}

        const Credentials credentials;
        /// When to replace the credentials ahead of their expiration.
        const TimePoint refresh_at;
        /// S3 rejected the credentials, and nobody tried to replace them after that.
        mutable std::atomic<bool> rejected = false;
        /// Rejections before this time are about the previous credentials.
        MonotonicTimePoint ignore_rejections_until;

        /// Failed attempts in a row to replace these credentials, and the last of them.
        UInt64 failures = 0;
        std::optional<Failure> last_failure;
        /// No fetch ahead of the expiration before this time.
        MonotonicTimePoint next_early_fetch_at;
        /// Until this time, the requests that need new credentials fail with `last_failure`. It is set only when such a fetch fails:
        /// failures ahead of the expiration do not delay the first fetch after it.
        MonotonicTimePoint next_required_fetch_at;
    };

    enum class Action
    {
        Use,
        FetchEarly,
        FetchRequired,
    };

    /// Throws the last failure if new credentials are required during the back-off.
    Action chooseAction(const State & current) const;

    /// Calls `fetch`. Exceptions are returned as `failure`, except cancellation, timeout and memory limit errors.
    std::optional<Credentials> callFetch(std::optional<Failure> & failure) const;
    Credentials handleFailure(const State & current, bool was_rejected, Failure failure);

    const FetchFunction fetch;
    const Clock clock;
    const MonotonicClock monotonic_clock;
    const LoggerPtr log;

    /// Requests read the current version without waiting for a fetch.
    MultiVersion<State> state;

    /// Held across a fetch, so only one request at a time fetches and publishes a version.
    std::mutex fetch_mutex;
};

/// The keys that sign the requests.
class RefreshableCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    using FetchFunction = RefreshableCredentials<Aws::Auth::AWSCredentials>::FetchFunction;

    /// `args` are the clocks of `RefreshableCredentials`.
    template <typename... Args>
    RefreshableCredentialsProvider(Aws::Auth::AWSCredentials initial_credentials, FetchFunction fetch, Args &&... args)
        : credentials(std::move(initial_credentials), std::move(fetch), std::forward<Args>(args)...)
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
    using FetchFunction = RefreshableCredentials<GCSToken>::FetchFunction;

    GCSTokenCredentialsProvider(GCSToken initial_token, FetchFunction fetch) : token(std::move(initial_token), std::move(fetch)) {}

    Aws::Auth::AWSCredentials GetAWSCredentials() override { return {}; }
    void SetNeedRefresh() override { token.setNeedRefresh(); }

    SecretString getToken();

private:
    RefreshableCredentials<GCSToken> token;
};

}

#endif
