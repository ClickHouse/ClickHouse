#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/defines.h>
#include <base/types.h>
#include <Common/Logger.h>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>

#include <chrono>
#include <functional>
#include <mutex>
#include <optional>

namespace DB::S3
{

/// Temporary credentials from a source that can give new ones, such as a data lake catalog that vends credentials.
/// The S3 clients that share the provider sign every request with the current credentials. After `SetNeedRefresh`, which
/// `S3::Client` calls when S3 rejects the credentials, one request fetches new ones and the others wait for them.
/// If there are no new credentials, the requests fail, and the next fetches back off.
///
/// The source may give the current credentials again, e.g. if it caches them: that is a successful fetch. A source that keeps
/// giving credentials that S3 rejects is bounded by the `ExpiredToken` retry timeout of the client (see `getClient`).
/// Cancellation, timeout and memory errors are not failures of the source: they propagate as they are and change nothing.
class RefreshableCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    /// New credentials, or `std::nullopt` if the source has none. May throw.
    using FetchFunction = std::function<std::optional<Aws::Auth::AWSCredentials>()>;
    /// For the back-off.
    using Clock = std::function<std::chrono::steady_clock::time_point()>;

    /// `initial_credentials` are used until S3 rejects them; nothing is fetched at construction.
    RefreshableCredentialsProvider(
        Aws::Auth::AWSCredentials initial_credentials,
        FetchFunction fetch_,
        Clock clock_ = [] { return std::chrono::steady_clock::now(); });

    Aws::Auth::AWSCredentials GetAWSCredentials() override;

    /// A `SetNeedRefresh` during a fetch is cleared when that fetch succeeds: it refers to the credentials being replaced.
    void SetNeedRefresh() override;

    /// For the client refresher of `S3ObjectStorage`: fetches once now, unless another request fetched while this one waited.
    /// No new credentials keep the current ones. Exceptions propagate, as the ones of the refresh callback do.
    void refreshNow();

private:
    using TimePoint = std::chrono::steady_clock::time_point;

    /// Why a fetch failed, without credential values.
    struct Failure
    {
        int code;
        String message;
    };

    /// What a request does before fetching: uses `use`, throws `failure`, or fetches if neither is set.
    struct Decision
    {
        std::optional<Aws::Auth::AWSCredentials> use;
        std::optional<Failure> failure;
    };

    Decision decide() const TSA_REQUIRES(state_mutex);

    /// Calls `fetch` outside of a fiber's cooperative mode, as a helper request.
    std::optional<Aws::Auth::AWSCredentials> callFetch() const;
    /// `callFetch`, with exceptions returned as `failure`, except cancellation, timeout and memory errors, which propagate.
    std::optional<Aws::Auth::AWSCredentials> fetchCredentials(std::optional<Failure> & failure) const;
    void install(Aws::Auth::AWSCredentials new_credentials) TSA_REQUIRES(state_mutex);

    const FetchFunction fetch;
    const Clock clock;
    const LoggerPtr log;

    /// Held across a fetch, so only one request fetches at a time. Like every `std::mutex`, it is Silk-aware: requests from
    /// fibers wait for it.
    std::mutex fetch_mutex;

    /// Never held across a fetch or a log message.
    mutable std::mutex state_mutex;
    Aws::Auth::AWSCredentials credentials TSA_GUARDED_BY(state_mutex);
    /// Set by `SetNeedRefresh` and cleared only by a successful fetch.
    bool need_refresh TSA_GUARDED_BY(state_mutex) = false;
    /// Incremented by each successful fetch, so a request that waited for another one's fetch does not fetch again.
    UInt64 generation TSA_GUARDED_BY(state_mutex) = 0;
    /// Failed fetches in a row, the last of them, and when the next fetch may be attempted.
    UInt64 failures TSA_GUARDED_BY(state_mutex) = 0;
    std::optional<Failure> last_failure TSA_GUARDED_BY(state_mutex);
    TimePoint next_attempt_at TSA_GUARDED_BY(state_mutex);
};

}

#endif
