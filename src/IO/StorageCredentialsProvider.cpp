#include <IO/StorageCredentialsProvider.h>

#include <Common/Exception.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/ProfileEvents.h>
#include <Common/Silk/FiberScheduler.h>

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

StorageCredentialsProvider::StorageCredentialsProvider(StorageCredentials initial_credentials, CredentialsSourcePtr source_)
    : state(std::make_unique<const State>(State{.credentials = std::move(initial_credentials), .generation = 0}))
    , source(std::move(source_))
{
}

StorageCredentials StorageCredentialsProvider::get() const
{
    return state.get()->credentials;
}

UInt64 StorageCredentialsProvider::getGeneration() const
{
    return state.get()->generation;
}

bool StorageCredentialsProvider::refreshRejected(UInt64 rejected_generation)
{
    std::lock_guard lock(refresh_mutex);
    const auto current = state.get();
    if (current->generation != rejected_generation)
        return true;

    /// The source, e.g. a catalog request, may use fiber-unaware transport, as `PocoHTTPClientGCPOAuth::getBearerToken` does.
    Silk::ThreadModeScope thread_mode;
    /// Not the connection of the request that needs the credentials.
    HTTPConnectionInfoHelperRequests helper_requests;

    auto fetched = source->fetch();
    if (!fetched || isEmpty(*fetched))
        return false;

    /// A client is built for one kind of credentials.
    if (fetched->index() != current->credentials.index())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The source of the storage credentials changed their type");

    state.set(std::make_unique<const State>(State{.credentials = std::move(*fetched), .generation = current->generation + 1}));
    ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshes);
    return true;
}

}
