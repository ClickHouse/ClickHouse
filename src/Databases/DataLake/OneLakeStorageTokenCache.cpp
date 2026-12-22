#include <Databases/DataLake/OneLakeStorageTokenCache.h>

#if USE_AZURE_BLOB_STORAGE

#include <azure/identity/client_secret_credential.hpp>

namespace DataLake
{

OneLakeStorageTokenCache::OneLakeStorageTokenCache(RequestToken request_token_)
    : request_token(std::move(request_token_))
{
}

std::pair<DB::SecretString, std::chrono::system_clock::time_point> OneLakeStorageTokenCache::getToken(
    const Azure::Core::Credentials::TokenRequestContext & request, const Azure::Core::Context & context)
{
    std::lock_guard lock(mutex);
    const Azure::DateTime now = std::chrono::system_clock::now();
    const bool needs_renewal = token.empty() || expires_on - now <= request.MinimumExpiration;
    if (needs_renewal)
    {
        const auto new_token = request_token(request, context);
        token = DB::SecretString(new_token.Token);
        expires_on = new_token.ExpiresOn;
    }
    return {token, static_cast<std::chrono::system_clock::time_point>(expires_on)};
}

void OneLakeStorageTokenCache::forgetRefusedToken(std::string_view refused_token)
{
    std::lock_guard lock(mutex);
    if (token == refused_token)
        token.clear();
}

std::shared_ptr<OneLakeStorageTokenCache> createOneLakeStorageTokenCache(
    const std::string & tenant_id, const std::string & client_id, const DB::SecretString & client_secret)
{
    return std::make_shared<OneLakeStorageTokenCache>(
        [tenant_id, client_id, client_secret](
            const Azure::Core::Credentials::TokenRequestContext & request, const Azure::Core::Context & context)
        {
            const Azure::Identity::ClientSecretCredential credential(tenant_id, client_id, std::string(client_secret));
            return credential.GetToken(request, context);
        });
}

}

#endif
