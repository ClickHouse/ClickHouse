#include <IO/StorageCredentialsProvider.h>

#include <Common/Exception.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/ProfileEvents.h>
#include <Common/Silk/FiberScheduler.h>
#include <Common/logger_useful.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event S3RefreshableCredentialsRefreshes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

using TimePoint = StorageCredentialsProvider::TimePoint;

/// How long before the expiration to refresh. The same as in the clients of Apache Iceberg.
constexpr std::chrono::minutes REFRESH_WINDOW{5};
/// The source can give the same credentials until they expire. Do not ask it for every request then.
constexpr std::chrono::seconds MIN_REFRESH_INTERVAL{10};

/// The credentials that are left with less than two windows are refreshed in the middle of the remaining time. So the interval
/// between the attempts halves while they fail, and short-lived credentials are not refreshed too often.
TimePoint getRefreshTime(const StorageCredentials & credentials, TimePoint now)
{
    /// Asking the source again before a rejection of expired credentials would only delay the request.
    if (!credentials.expires_at || *credentials.expires_at <= now)
        return TimePoint::max();

    const auto remaining = *credentials.expires_at - now;
    const auto window = std::min<TimePoint::duration>(REFRESH_WINDOW, remaining / 2);
    return std::max<TimePoint>(*credentials.expires_at - window, now + MIN_REFRESH_INTERVAL);
}

}

StorageCredentialsProvider::State::State(StorageCredentials credentials_, UInt64 generation_, TimePoint now)
    : credentials(std::move(credentials_))
    , generation(generation_)
    , refresh_at(getRefreshTime(credentials, now))
{
}

StorageCredentialsProvider::StorageCredentialsProvider(
    StorageCredentials initial_credentials, CredentialsSourcePtr source_, Clock clock_)
    : clock(std::move(clock_))
    , state(std::make_unique<const State>(std::move(initial_credentials), /* generation = */ 0, clock()))
    , source(std::move(source_))
    , log(getLogger("StorageCredentialsProvider"))
{
}

StorageCredentials StorageCredentialsProvider::get()
{
    refreshIfExpiresSoon();
    return state.get()->credentials;
}

UInt64 StorageCredentialsProvider::getGeneration() const
{
    return state.get()->generation;
}

bool StorageCredentialsProvider::refreshRejected(UInt64 rejected_generation)
{
    std::lock_guard lock(refresh_mutex);
    if (getGeneration() != rejected_generation)
        return true;

    return refresh();
}

void StorageCredentialsProvider::refreshIfExpiresSoon()
{
    if (!expiresSoon())
        return;

    /// Another request is refreshing them. The current ones are still valid.
    if (!refresh_mutex.try_lock())
        return;
    std::lock_guard lock(refresh_mutex, std::adopt_lock);

    /// Another request has just refreshed them.
    if (!expiresSoon())
        return;

    try
    {
        if (refresh())
            return;
        LOG_WARNING(log, "The source has no new credentials to replace the ones that expire soon");
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot refresh the credentials that expire soon", LogsLevel::warning);
    }

    /// Keep the current credentials, and schedule the next attempt.
    const auto current = state.get();
    state.set(std::make_unique<const State>(current->credentials, current->generation, clock()));
}

bool StorageCredentialsProvider::expiresSoon() const
{
    return clock() >= state.get()->refresh_at;
}

bool StorageCredentialsProvider::refresh()
{
    /// The source, e.g. a catalog request, may use fiber-unaware transport, as `PocoHTTPClientGCPOAuth::getBearerToken` does.
    Silk::ThreadModeScope thread_mode;
    /// Not the connection of the request that needs the credentials.
    HTTPConnectionInfoHelperRequests helper_requests;

    auto fetched = source->fetch();
    if (!fetched || isEmpty(*fetched))
        return false;

    const auto current = state.get();
    /// A client is built for one kind of credentials.
    if (fetched->value.index() != current->credentials.value.index())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The source of the storage credentials changed their type");

    state.set(std::make_unique<const State>(std::move(*fetched), current->generation + 1, clock()));
    ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshes);
    return true;
}

}
