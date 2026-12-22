#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <gtest/gtest.h>

#include <Databases/DataLake/OneLakeStorageTokenCache.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/RefusedTokenPolicy.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <azure/core/http/raw_response.hpp>
#include <azure/core/http/transport.hpp>
#include <azure/core/io/body_stream.hpp>
#include <azure/storage/blobs/blob_container_client.hpp>
#include <azure/storage/common/storage_exception.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using DataLake::OneLakeStorageTokenCache;

namespace
{

struct FakeAuthority
{
    std::chrono::system_clock::duration lifetime;
    std::chrono::milliseconds latency{0};
    std::atomic<size_t> requests = 0;

    OneLakeStorageTokenCache::RequestToken requestToken()
    {
        return [this](const Azure::Core::Credentials::TokenRequestContext &, const Azure::Core::Context &)
        {
            std::this_thread::sleep_for(latency);
            const size_t number = ++requests;
            return Azure::Core::Credentials::AccessToken{
                .Token = "token-" + std::to_string(number), .ExpiresOn = std::chrono::system_clock::now() + lifetime};
        };
    }
};

Azure::Core::Credentials::TokenRequestContext storageTokenRequest()
{
    Azure::Core::Credentials::TokenRequestContext request;
    request.Scopes = {"https://storage.azure.com/.default"};
    return request;
}

std::string tokenOf(OneLakeStorageTokenCache & cache, const Azure::Core::Credentials::TokenRequestContext & request = storageTokenRequest())
{
    return std::string(cache.getToken(request, Azure::Core::Context{}).first);
}

std::vector<std::string> tokensOfConcurrentCallers(OneLakeStorageTokenCache & cache)
{
    std::vector<std::string> tokens(8);
    std::vector<std::thread> callers;
    for (size_t caller = 0; caller < tokens.size(); ++caller)
        callers.emplace_back([&, caller] { tokens[caller] = tokenOf(cache); });
    for (auto & thread : callers)
        thread.join();
    return tokens;
}

class RefusingStorageTransport : public Azure::Core::Http::HttpTransport
{
public:
    RefusingStorageTransport(std::string refused_token_, Azure::Core::Http::HttpStatusCode refusal_)
        : refused_token(std::move(refused_token_))
        , refusal(refusal_)
    {}

    std::unique_ptr<Azure::Core::Http::RawResponse> Send(Azure::Core::Http::Request & request, const Azure::Core::Context &) override
    {
        tokens.push_back(request.GetHeader("authorization").Value().substr(std::string_view("Bearer ").size()));
        if (tokens.back() == refused_token)
            return answer(refusal, "Refused");
        return answer(Azure::Core::Http::HttpStatusCode::NotFound, "BlobNotFound");
    }

    std::vector<std::string> tokens;

private:
    static std::unique_ptr<Azure::Core::Http::RawResponse> answer(Azure::Core::Http::HttpStatusCode status, const std::string & error_code)
    {
        static constexpr uint8_t empty_body[1] = {};
        auto response = std::make_unique<Azure::Core::Http::RawResponse>(1, 1, status, error_code);
        response->SetHeader("Content-Length", "0");
        response->SetHeader("x-ms-error-code", error_code);
        response->SetBodyStream(std::make_unique<Azure::Core::IO::MemoryBodyStream>(empty_body, 0));
        return response;
    }

    const std::string refused_token;
    const Azure::Core::Http::HttpStatusCode refusal;
};

Azure::Storage::Blobs::BlobContainerClient makeOneLakeClient(
    const std::shared_ptr<OneLakeStorageTokenCache> & cache, const std::shared_ptr<RefusingStorageTransport> & transport)
{
    auto credential = std::make_shared<DB::AzureBlobStorage::TokenProviderCredential>(
        [cache](const auto & request, const auto & context) { return cache->getToken(request, context); });
    Azure::Storage::Blobs::BlobClientOptions options;
    options.Retry.MaxRetries = 0;
    options.Transport.Transport = transport;
    options.PerRetryPolicies.push_back(std::make_unique<DB::AzureBlobStorage::RefusedTokenPolicy>(
        [cache](std::string_view refused_token) { cache->forgetRefusedToken(refused_token); }));
    return Azure::Storage::Blobs::BlobContainerClient("https://onelake.blob.fabric.microsoft.com/ws", credential, options);
}

}

TEST(OneLakeStorageTokenCache, ReusesAValidToken)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1)};
    OneLakeStorageTokenCache cache(authority.requestToken());

    EXPECT_EQ(tokenOf(cache), "token-1");
    EXPECT_EQ(tokenOf(cache), "token-1");
    EXPECT_EQ(authority.requests.load(), 1u);
}

TEST(OneLakeStorageTokenCache, RenewsATokenThatExpiresWithinTheMinimumExpiration)
{
    FakeAuthority authority{.lifetime = std::chrono::minutes(1)};
    OneLakeStorageTokenCache cache(authority.requestToken());

    tokenOf(cache);
    EXPECT_EQ(tokenOf(cache), "token-2");
    EXPECT_EQ(authority.requests.load(), 2u);
}

TEST(OneLakeStorageTokenCache, RenewsWhenTheRequestForcesIt)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1)};
    OneLakeStorageTokenCache cache(authority.requestToken());
    tokenOf(cache);

    auto forced_request = storageTokenRequest();
    forced_request.MinimumExpiration = Azure::DateTime::duration::max();
    EXPECT_EQ(tokenOf(cache, forced_request), "token-2");
    EXPECT_EQ(authority.requests.load(), 2u);
}

TEST(OneLakeStorageTokenCache, RequestsOneTokenForConcurrentCallers)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1), .latency = std::chrono::milliseconds(100)};
    OneLakeStorageTokenCache cache(authority.requestToken());

    EXPECT_EQ(tokensOfConcurrentCallers(cache), std::vector<std::string>(8, "token-1"));
    EXPECT_EQ(authority.requests.load(), 1u);
}

TEST(OneLakeStorageTokenCache, ANewClientGetsANewTokenAfterTheStorageRefusesOne)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1)};
    const auto cache = std::make_shared<OneLakeStorageTokenCache>(authority.requestToken());
    const auto transport = std::make_shared<RefusingStorageTransport>("token-1", Azure::Core::Http::HttpStatusCode::Unauthorized);

    for (size_t query = 0; query < 3; ++query)
        EXPECT_THROW(makeOneLakeClient(cache, transport).GetBlobClient("t1").GetProperties(), Azure::Storage::StorageException);

    EXPECT_EQ(transport->tokens, (std::vector<std::string>{"token-1", "token-2", "token-2"}));
    EXPECT_EQ(authority.requests.load(), 2u);
}

TEST(OneLakeStorageTokenCache, ANewClientGetsANewTokenAfterTheStorageForbidsOne)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1)};
    const auto cache = std::make_shared<OneLakeStorageTokenCache>(authority.requestToken());
    const auto transport = std::make_shared<RefusingStorageTransport>("token-1", Azure::Core::Http::HttpStatusCode::Forbidden);

    for (size_t query = 0; query < 3; ++query)
        EXPECT_THROW(makeOneLakeClient(cache, transport).GetBlobClient("t1").GetProperties(), Azure::Storage::StorageException);

    EXPECT_EQ(transport->tokens, (std::vector<std::string>{"token-1", "token-2", "token-2"}));
    EXPECT_EQ(authority.requests.load(), 2u);
}

TEST(OneLakeStorageTokenCache, KeepsANewerTokenWhenAnOlderOneIsRefused)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1)};
    OneLakeStorageTokenCache cache(authority.requestToken());
    tokenOf(cache);
    auto forced_request = storageTokenRequest();
    forced_request.MinimumExpiration = Azure::DateTime::duration::max();
    tokenOf(cache, forced_request);

    cache.forgetRefusedToken("token-1");

    EXPECT_EQ(tokenOf(cache), "token-2");
    EXPECT_EQ(authority.requests.load(), 2u);
}

TEST(OneLakeStorageTokenCache, RenewsOnceAfterSeveralRefusalsOfTheSameToken)
{
    FakeAuthority authority{.lifetime = std::chrono::hours(1), .latency = std::chrono::milliseconds(100)};
    OneLakeStorageTokenCache cache(authority.requestToken());
    tokenOf(cache);
    for (size_t refusal = 0; refusal < 3; ++refusal)
        cache.forgetRefusedToken("token-1");

    EXPECT_EQ(tokensOfConcurrentCallers(cache), std::vector<std::string>(8, "token-2"));
    EXPECT_EQ(authority.requests.load(), 2u);
}

#endif
