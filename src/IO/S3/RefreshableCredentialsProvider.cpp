#include <IO/S3/RefreshableCredentialsProvider.h>

#if USE_AWS_S3

#include <IO/GCPOAuth.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/ProfileEvents.h>
#include <Common/Silk/FiberScheduler.h>

namespace ProfileEvents
{
    extern const Event S3RefreshableCredentialsRefreshes;
}

namespace DB::S3
{

template <typename Credentials>
Credentials RefreshableCredentials<Credentials>::get()
{
    std::lock_guard lock(mutex);
    if (need_refresh)
    {
        /// The source, e.g. a catalog request, may use fiber-unaware transport, as `PocoHTTPClientGCPOAuth::getBearerToken` does.
        Silk::ThreadModeScope thread_mode;
        /// Not the connection of the S3 request that needs the credentials.
        HTTPConnectionInfoHelperRequests helper_requests;

        if (auto fetched = fetch())
        {
            credentials = std::move(*fetched);
            ProfileEvents::increment(ProfileEvents::S3RefreshableCredentialsRefreshes);
        }
        need_refresh = false;
    }
    return credentials;
}

template class RefreshableCredentials<Aws::Auth::AWSCredentials>;
template class RefreshableCredentials<SecretString>;

SecretString GCSTokenCredentialsProvider::getToken()
{
    auto result = token.get();
    checkGCPOAuthAccessToken(result);
    return result;
}

}

#endif
