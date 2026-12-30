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
    : source(std::move(source_))
    , credentials(std::move(initial_credentials))
{
}

StorageCredentials StorageCredentialsProvider::get() const
{
    std::lock_guard lock(mutex);
    return credentials;
}

UInt64 StorageCredentialsProvider::getGeneration() const
{
    std::lock_guard lock(mutex);
    return generation;
}

bool StorageCredentialsProvider::refreshRejected(UInt64 rejected_generation)
{
    std::lock_guard lock(mutex);
    if (generation != rejected_generation)
        return true;

    /// The source, e.g. a catalog request, may use fiber-unaware transport, as `PocoHTTPClientGCPOAuth::getBearerToken` does.
    Silk::ThreadModeScope thread_mode;
    /// Not the connection of the request that needs the credentials.
    HTTPConnectionInfoHelperRequests helper_requests;

    auto fetched = source->fetch();
    if (!fetched || isEmpty(*fetched))
        return false;

    /// A client is built for one kind of credentials.
    if (fetched->index() != credentials.index())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The source of the storage credentials changed their type");

    credentials = std::move(*fetched);
    ++generation;
    ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshes);
    return true;
}

}
