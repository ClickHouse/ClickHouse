#include <IO/S3/RefreshableCredentialsProvider.h>

#if USE_AWS_S3

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/ProfileEvents.h>
#include <Common/Silk/FiberScheduler.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>

#include <Poco/Exception.h>

#include <algorithm>
#include <new>

namespace ProfileEvents
{
    extern const Event S3RefreshableCredentialsRefreshes;
    extern const Event S3RefreshableCredentialsRefreshFailures;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int S3_ERROR;
    extern const int TIMEOUT_EXCEEDED;
}

namespace S3
{

namespace
{

constexpr UInt64 MAX_BACKOFF_SECONDS = 60;

/// 1 s after the first failure, doubling after each next one, up to `MAX_BACKOFF_SECONDS`.
std::chrono::seconds getBackoff(UInt64 failures)
{
    chassert(failures > 0);
    return std::chrono::seconds(failures > 6 ? MAX_BACKOFF_SECONDS : std::min(MAX_BACKOFF_SECONDS, UInt64{1} << (failures - 1)));
}

/// Not failures of the source: they propagate as they are, and change no state.
bool isNotFailureOfSource(std::optional<int> code)
{
    if (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled())
        return true;
    return code
        && (*code == ErrorCodes::QUERY_WAS_CANCELLED || *code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT
            || *code == ErrorCodes::TIMEOUT_EXCEEDED || *code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
            || *code == ErrorCodes::CANNOT_ALLOCATE_MEMORY);
}

/// Why `fetched` cannot replace the current credentials, if it cannot.
std::optional<String> getReasonToReject(const std::optional<Aws::Auth::AWSCredentials> & fetched)
{
    if (!fetched)
        return "the source gave no credentials";
    if (fetched->GetAWSAccessKeyId().empty() || fetched->GetAWSSecretKey().empty())
        return "the source gave empty credentials";
    return std::nullopt;
}

[[noreturn]] void throwCannotRefresh(int code, const String & cause)
{
    throw Exception(code, "Cannot refresh the temporary S3 credentials that S3 rejected: {}", cause);
}

}

RefreshableCredentialsProvider::RefreshableCredentialsProvider(
    Aws::Auth::AWSCredentials initial_credentials, FetchFunction fetch_, Clock clock_)
    : fetch(std::move(fetch_))
    , clock(std::move(clock_))
    , log(getLogger("RefreshableCredentialsProvider"))
    , credentials(std::move(initial_credentials))
{
}

RefreshableCredentialsProvider::Decision RefreshableCredentialsProvider::decide() const
{
    Decision decision;
    if (!need_refresh)
        decision.use = credentials;
    else if (last_failure && clock() < next_attempt_at)
        decision.failure = last_failure;
    return decision;
}

std::optional<Aws::Auth::AWSCredentials> RefreshableCredentialsProvider::callFetch() const
{
    /// The source, e.g. a catalog request, may use fiber-unaware transport, as `PocoHTTPClientGCPOAuth::getBearerToken` does.
    Silk::ThreadModeScope thread_mode;
    /// Not the connection of the S3 request that is being signed.
    HTTPConnectionInfoHelperRequests helper_requests;
    return fetch();
}

std::optional<Aws::Auth::AWSCredentials> RefreshableCredentialsProvider::fetchCredentials(std::optional<Failure> & failure) const
{
    try
    {
        return callFetch();
    }
    catch (const Exception & e)
    {
        if (isNotFailureOfSource(e.code()))
            throw;
        failure = Failure{.code = e.code(), .message = e.message()};
    }
    catch (const Poco::Exception & e)
    {
        if (isNotFailureOfSource(std::nullopt))
            throw;
        /// Not rethrown as is: e.g. a `Poco::Net::NetException` of the source would be retried by `S3::Client` as a network
        /// error of S3.
        failure = Failure{.code = ErrorCodes::S3_ERROR, .message = e.displayText()};
    }
    catch (const std::bad_alloc &)
    {
        throw;
    }
    catch (...)
    {
        if (isNotFailureOfSource(std::nullopt))
            throw;
        failure = Failure{.code = getCurrentExceptionCode(), .message = getCurrentExceptionMessage(/* with_stacktrace = */ false)};
    }
    return std::nullopt;
}

void RefreshableCredentialsProvider::install(Aws::Auth::AWSCredentials new_credentials)
{
    credentials = std::move(new_credentials);
    ++generation;
    need_refresh = false;
    failures = 0;
    last_failure.reset();
    ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshes);
}

Aws::Auth::AWSCredentials RefreshableCredentialsProvider::GetAWSCredentials()
{
    UInt64 seen_generation = 0;
    Decision decision;
    {
        std::lock_guard lock(state_mutex);
        decision = decide();
        seen_generation = generation;
    }

    if (!decision.use && !decision.failure)
    {
        std::lock_guard fetch_lock(fetch_mutex);
        {
            std::lock_guard lock(state_mutex);
            /// Another request may have fetched, or failed to, while this one waited.
            if (generation != seen_generation)
                return credentials;
            decision = decide();
        }

        if (!decision.use && !decision.failure)
        {
            std::optional<Failure> failure;
            auto fetched = fetchCredentials(failure);
            if (!failure)
            {
                if (auto reason = getReasonToReject(fetched))
                    failure = Failure{.code = ErrorCodes::S3_ERROR, .message = std::move(*reason)};
            }

            if (failure)
            {
                ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshFailures);
                std::lock_guard lock(state_mutex);
                ++failures;
                next_attempt_at = clock() + getBackoff(failures);
                last_failure = failure;
                decision.failure = std::move(failure);
            }
            else
            {
                {
                    std::lock_guard lock(state_mutex);
                    install(*fetched);
                }
                LOG_INFO(log, "Refreshed the temporary S3 credentials that S3 rejected");
                decision.use = std::move(fetched);
            }
        }
    }

    if (decision.failure)
        throwCannotRefresh(decision.failure->code, decision.failure->message);
    return std::move(*decision.use);
}

void RefreshableCredentialsProvider::SetNeedRefresh()
{
    std::lock_guard lock(state_mutex);
    need_refresh = true;
}

void RefreshableCredentialsProvider::refreshNow()
{
    UInt64 seen_generation = 0;
    {
        std::lock_guard lock(state_mutex);
        seen_generation = generation;
    }

    std::lock_guard fetch_lock(fetch_mutex);
    {
        std::lock_guard lock(state_mutex);
        if (generation != seen_generation)
            return;
    }

    auto fetched = callFetch();
    if (auto reason = getReasonToReject(fetched))
    {
        LOG_WARNING(log, "Keeping the current temporary S3 credentials: {}", *reason);
        return;
    }

    {
        std::lock_guard lock(state_mutex);
        install(std::move(*fetched));
    }
    LOG_INFO(log, "Refreshed the temporary S3 credentials");
}

}

}

#endif
