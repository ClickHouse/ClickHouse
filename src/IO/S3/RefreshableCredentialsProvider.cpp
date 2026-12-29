#include <IO/S3/RefreshableCredentialsProvider.h>

#if USE_AWS_S3

#include <IO/GCPOAuth.h>
#include <IO/S3Defines.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/Exception.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/ProfileEvents.h>
#include <Common/Silk/FiberScheduler.h>
#include <Common/logger_useful.h>

#include <aws/core/utils/DateTime.h>

#include <algorithm>
#include <exception>

namespace ProfileEvents
{
    extern const Event S3RefreshableCredentialsRefreshes;
    extern const Event S3RefreshableCredentialsRefreshFailures;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int S3_ERROR;
}

namespace S3
{

namespace
{

using TimePoint = std::chrono::system_clock::time_point;

constexpr TimePoint UNKNOWN_EXPIRATION = TimePoint::max();
constexpr UInt64 MAX_BACKOFF_SECONDS = 60;

TimePoint getExpiration(const Aws::Auth::AWSCredentials & credentials)
{
    return credentials.GetExpiration().UnderlyingTimestamp();
}

TimePoint getExpiration(const GCSToken & token)
{
    return token.expiration;
}

bool isEmpty(const Aws::Auth::AWSCredentials & credentials)
{
    return credentials.GetAWSAccessKeyId().empty() || credentials.GetAWSSecretKey().empty();
}

bool isEmpty(const GCSToken & token)
{
    return token.token.empty();
}

bool isSame(const Aws::Auth::AWSCredentials & left, const Aws::Auth::AWSCredentials & right)
{
    return left.GetAWSAccessKeyId() == right.GetAWSAccessKeyId() && left.GetAWSSecretKey() == right.GetAWSSecretKey()
        && left.GetSessionToken() == right.GetSessionToken();
}

bool isSame(const GCSToken & left, const GCSToken & right)
{
    return left.token == right.token;
}

template <typename Credentials>
bool isExpired(const Credentials & credentials, TimePoint now)
{
    const auto expiration = getExpiration(credentials);
    return expiration != UNKNOWN_EXPIRATION && now >= expiration;
}

/// Not earlier than half of the remaining lifetime: credentials that live shorter than the window would be fetched all the time.
template <typename Credentials>
TimePoint getRefreshTime(const Credentials & credentials, TimePoint now)
{
    const auto expiration = getExpiration(credentials);
    if (expiration == UNKNOWN_EXPIRATION || expiration <= now)
        return expiration;
    return std::max(expiration - std::chrono::seconds(DEFAULT_EXPIRATION_WINDOW_SECONDS), now + (expiration - now) / 2);
}

String formatExpiration(TimePoint expiration)
{
    if (expiration == UNKNOWN_EXPIRATION)
        return "an unknown time";
    return String(Aws::Utils::DateTime(expiration).ToGmtString(Aws::Utils::DateFormat::ISO_8601));
}

/// 1 s after the first failure, doubling after each next one, up to `MAX_BACKOFF_SECONDS`.
std::chrono::seconds getBackoff(UInt64 failures)
{
    chassert(failures > 0);
    return std::chrono::seconds(failures > 6 ? MAX_BACKOFF_SECONDS : std::min(MAX_BACKOFF_SECONDS, UInt64{1} << (failures - 1)));
}

/// Why `fetched` cannot replace the current credentials, if it cannot.
template <typename Credentials>
std::optional<String> getReasonToReject(const std::optional<Credentials> & fetched, TimePoint now)
{
    if (!fetched)
        return "the source gave no credentials";
    if (isEmpty(*fetched))
        return "the source gave empty credentials";
    if (isExpired(*fetched, now))
        return fmt::format("the source gave credentials that expired at {}", formatExpiration(getExpiration(*fetched)));
    return std::nullopt;
}

template <typename Credentials>
[[noreturn]] void throwCannotRefresh(const Credentials & credentials, TimePoint now, int code, const String & cause)
{
    if (isExpired(credentials, now))
        throw Exception(
            code, "Cannot refresh the temporary credentials that expired at {}: {}", formatExpiration(getExpiration(credentials)), cause);
    throw Exception(code, "Cannot refresh the temporary credentials that the storage rejected: {}", cause);
}

}

template <typename Credentials>
RefreshableCredentials<Credentials>::RefreshableCredentials(
    Credentials initial_credentials, FetchFunction fetch_, Clock clock_, MonotonicClock monotonic_clock_)
    : fetch(std::move(fetch_))
    , clock(std::move(clock_))
    , monotonic_clock(std::move(monotonic_clock_))
    , log(getLogger("RefreshableCredentials"))
{
    const auto refresh_at = getRefreshTime(initial_credentials, clock());
    state.set(std::make_unique<const State>(std::move(initial_credentials), refresh_at));
}

template <typename Credentials>
typename RefreshableCredentials<Credentials>::Action RefreshableCredentials<Credentials>::chooseAction(const State & current) const
{
    const auto now = clock();
    const auto monotonic_now = monotonic_clock();

    if (current.rejected || isExpired(current.credentials, now))
    {
        if (!current.last_failure || monotonic_now >= current.next_required_fetch_at)
            return Action::FetchRequired;
        /// The rejection is reported once: other requests may still succeed with these credentials, e.g. after `AccessDenied`.
        current.rejected = false;
        throwCannotRefresh(current.credentials, now, current.last_failure->code, current.last_failure->message);
    }

    /// `refresh_at` is `max` if the expiration is unknown.
    if (now >= current.refresh_at && monotonic_now >= current.next_early_fetch_at)
        return Action::FetchEarly;
    return Action::Use;
}

template <typename Credentials>
std::optional<Credentials> RefreshableCredentials<Credentials>::callFetch(std::optional<Failure> & failure) const
{
    /// The source, e.g. a catalog request, may use fiber-unaware transport, as `PocoHTTPClientGCPOAuth::getBearerToken` does.
    Silk::ThreadModeScope thread_mode;
    /// Not the connection of the S3 request that needs the credentials.
    HTTPConnectionInfoHelperRequests helper_requests;
    try
    {
        return fetch();
    }
    catch (...)
    {
        const int code = getCurrentExceptionCode();
        if (isQueryCancellation(std::current_exception()) || isNotEnoughMemoryErrorCode(code))
            throw;
        /// Not rethrown as is: e.g. a `Poco::Net::NetException` of the source would be retried by `S3::Client` as a network
        /// error of S3.
        failure = Failure{
            .code = code,
            .message = getCurrentExceptionMessage(
                /* with_stacktrace = */ false, /* check_embedded_stacktrace = */ false, /* with_extra_info = */ false, /* with_version = */ false)};
    }
    return std::nullopt;
}

template <typename Credentials>
Credentials RefreshableCredentials<Credentials>::get()
{
    auto current = state.get();
    auto action = chooseAction(*current);
    if (action == Action::Use)
        return current->credentials;

    std::unique_lock lock(fetch_mutex, std::defer_lock);
    if (action == Action::FetchRequired)
        lock.lock();
    else if (!lock.try_lock())
        return current->credentials;

    /// Another request may have fetched, or failed to, before this one got the lock.
    current = state.get();
    action = chooseAction(*current);
    if (action == Action::Use)
        return current->credentials;

    const bool was_rejected = current->rejected;
    std::optional<Failure> failure;
    auto fetched = callFetch(failure);
    const auto now = clock();
    if (!failure)
    {
        if (auto reason = getReasonToReject(fetched, now))
            failure = Failure{.code = ErrorCodes::S3_ERROR, .message = std::move(*reason)};
    }
    if (failure)
        return handleFailure(*current, was_rejected, std::move(*failure));

    auto refreshed = std::make_unique<State>(*fetched, getRefreshTime(*fetched, now));
    refreshed->next_early_fetch_at = monotonic_clock() + MIN_FETCH_INTERVAL;
    if (!isSame(*fetched, current->credentials))
        refreshed->ignore_rejections_until = refreshed->next_early_fetch_at;
    state.set(std::move(refreshed));

    ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshes);
    LOG_INFO(log, "Refreshed the temporary credentials, the new ones expire at {}", formatExpiration(getExpiration(*fetched)));
    return std::move(*fetched);
}

template <typename Credentials>
Credentials RefreshableCredentials<Credentials>::handleFailure(const State & current, bool was_rejected, Failure failure)
{
    ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshFailures);

    const auto now = clock();
    const auto monotonic_now = monotonic_clock();
    const bool required = was_rejected || isExpired(current.credentials, now);

    auto failed = std::make_unique<State>(current.credentials, current.refresh_at);
    failed->failures = current.failures + 1;
    failed->last_failure = failure;
    const auto backoff = getBackoff(failed->failures);
    failed->next_early_fetch_at = monotonic_now + std::max(backoff, MIN_FETCH_INTERVAL);
    failed->next_required_fetch_at = required ? monotonic_now + backoff : current.next_required_fetch_at;
    failed->ignore_rejections_until = current.ignore_rejections_until;
    /// This request reports the rejection that it saw. One that came during the fetch is left for the request that got it.
    failed->rejected = !was_rejected && current.rejected;
    state.set(std::move(failed));

    if (required)
        throwCannotRefresh(current.credentials, now, failure.code, failure.message);

    LOG_WARNING(
        log,
        "Cannot refresh the temporary credentials ahead of their expiration at {}, keeping them: {}",
        formatExpiration(getExpiration(current.credentials)),
        failure.message);
    return current.credentials;
}

template <typename Credentials>
void RefreshableCredentials<Credentials>::setNeedRefresh()
{
    const auto current = state.get();
    if (monotonic_clock() >= current->ignore_rejections_until)
        current->rejected = true;
}

template class RefreshableCredentials<Aws::Auth::AWSCredentials>;
template class RefreshableCredentials<GCSToken>;

SecretString GCSTokenCredentialsProvider::getToken()
{
    auto result = token.get().token;
    checkGCPOAuthAccessToken(result);
    return result;
}

}

}

#endif
