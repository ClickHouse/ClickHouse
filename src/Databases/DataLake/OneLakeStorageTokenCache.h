#pragma once

#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <base/defines.h>
#include <Common/SecretString.h>

#include <azure/core/credentials/credentials.hpp>

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>

namespace DataLake
{

class OneLakeStorageTokenCache
{
public:
    using RequestToken = std::function<Azure::Core::Credentials::AccessToken(
        const Azure::Core::Credentials::TokenRequestContext &, const Azure::Core::Context &)>;

    explicit OneLakeStorageTokenCache(RequestToken request_token_);

    std::pair<DB::SecretString, std::chrono::system_clock::time_point> getToken(
        const Azure::Core::Credentials::TokenRequestContext & request, const Azure::Core::Context & context);

    void forgetRefusedToken(std::string_view refused_token);

private:
    const RequestToken request_token;

    std::mutex mutex;
    DB::SecretString token TSA_GUARDED_BY(mutex);
    Azure::DateTime expires_on TSA_GUARDED_BY(mutex);
};

std::shared_ptr<OneLakeStorageTokenCache> createOneLakeStorageTokenCache(
    const std::string & tenant_id, const std::string & client_id, const DB::SecretString & client_secret);

}

#endif
