#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/defines.h>
#include <base/types.h>
#include <Common/Logger.h>
#include <Common/MultiVersion.h>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>

#include <atomic>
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

    /// Marks the current credentials as rejected. If a fetch is running, its new credentials are not marked.
    void SetNeedRefresh() override;

    /// Fetches once now, unless another request fetched while this one waited. For errors that do not prove that the credentials
    /// are not valid any more, such as `AccessDenied`: if the source gives no new credentials, the current ones stay in use, and
    /// the result is `false`. Exceptions of the source propagate.
    bool refreshNow();

private:
    using TimePoint = std::chrono::steady_clock::time_point;

    /// Why a fetch failed, without credential values.
    struct Failure
    {
        int code;
        String message;
    };

    /// One version of the credentials. Only `rejected` changes after the version is published.
    struct State
    {
        explicit State(Aws::Auth::AWSCredentials credentials_) : credentials(std::move(credentials_)) {}

        const Aws::Auth::AWSCredentials credentials;
        /// S3 rejected these credentials, so a request must not use them.
        mutable std::atomic<bool> rejected = false;

        /// Failed attempts in a row to replace these credentials, the last of them, and when the next one may be made.
        UInt64 failures = 0;
        std::optional<Failure> last_failure;
        TimePoint next_attempt_at;
    };

    /// The credentials of `current` if S3 did not reject them. Throws the last failure during the back-off.
    /// `std::nullopt` means that new credentials have to be fetched.
    std::optional<Aws::Auth::AWSCredentials> tryGetCredentials(const State & current) const;

    /// Calls `fetch` outside of a fiber's cooperative mode, as a helper request.
    std::optional<Aws::Auth::AWSCredentials> callFetch() const;
    /// `callFetch`, with exceptions returned as `failure`, except cancellation, timeout and memory errors, which propagate.
    std::optional<Aws::Auth::AWSCredentials> fetchCredentials(std::optional<Failure> & failure) const;
    void install(Aws::Auth::AWSCredentials new_credentials) TSA_REQUIRES(fetch_mutex);

    const FetchFunction fetch;
    const Clock clock;
    const LoggerPtr log;

    /// Requests read the current version without waiting for a fetch.
    MultiVersion<State> state;

    /// Held across a fetch, so only one request fetches and publishes a version at a time. Like every `std::mutex`, it is
    /// Silk-aware: requests from fibers wait for it.
    std::mutex fetch_mutex;
};

}

#endif
