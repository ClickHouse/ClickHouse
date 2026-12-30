#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3

#include <Common/RemoteHostFilter.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <IO/S3/Client.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/RefreshableCredentialsProvider.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3/URI.h>
#include <IO/S3Settings.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>

using namespace DB;

namespace
{

std::shared_ptr<S3::GCSTokenCredentialsProvider> createTokenProvider(const String & token)
{
    return std::make_shared<S3::GCSTokenCredentialsProvider>(
        SecretString(token), []() -> std::optional<SecretString> { return SecretString("refreshed_token"); });
}

/// Like the storage of a data lake table with a catalog-vended GCS token: `NOSIGN`, and the token is not in the headers.
std::unique_ptr<S3ObjectStorage> createStorage(const std::shared_ptr<S3::GCSTokenCredentialsProvider> & token_provider)
{
    const S3::URI uri("http://localhost:11111/bucket/table/data.parquet");
    static const RemoteHostFilter remote_host_filter;
    auto client_configuration = S3::ClientFactory::instance().createClientConfiguration(
        "us-east-1",
        remote_host_filter,
        /* s3_max_redirects = */ 0,
        S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error = */ false,
        /* s3_slow_all_threads_after_retryable_error = */ false,
        /* enable_s3_requests_logging = */ false,
        /* group = */ HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        uri.uri.getScheme());
    client_configuration.endpointOverride = uri.endpoint;
    client_configuration.gcs_token_provider = token_provider;

    auto client = S3::ClientFactory::instance().create(
        client_configuration,
        S3::ClientSettings{.use_virtual_addressing = uri.is_virtual_hosted_style},
        /* access_key_id = */ "",
        /* secret_access_key = */ "",
        /* server_side_encryption_customer_key_base64 = */ "",
        {},
        {},
        S3::CredentialsConfiguration{.no_sign_request = true, .credentials_provider = token_provider});

    return std::make_unique<S3ObjectStorage>(
        std::move(client),
        std::make_unique<S3Settings>(),
        uri,
        S3Capabilities{},
        /* key_generator_ = */ nullptr,
        "StorageS3",
        /* for_disk_s3_ = */ false,
        /* credentials_provider_ = */ nullptr,
        /* client_restricts_server_credentials_ = */ false);
}

}

/// Readers with different tokens must not share the entries of the page cache and the content caches.
TEST(ObjectStorageCredentialsIdentity, GCSTokenIsPartOfIdentity)
{
    auto anonymous = createStorage(nullptr);
    auto with_token_a = createStorage(createTokenProvider("token_a"));
    auto with_token_b = createStorage(createTokenProvider("token_b"));
    auto with_token_a_again = createStorage(createTokenProvider("token_a"));

    const auto anonymous_identity = getCredentialsIdentity(*anonymous);
    const auto identity_a = getCredentialsIdentity(*with_token_a);
    const auto identity_b = getCredentialsIdentity(*with_token_b);
    ASSERT_TRUE(anonymous_identity && identity_a && identity_b);

    EXPECT_NE(*identity_a, *identity_b);
    EXPECT_NE(*identity_a, *anonymous_identity);
    /// The same token keeps the same identity, so the caches still work.
    EXPECT_EQ(getCredentialsIdentity(*with_token_a_again), identity_a);
}

/// A rejected token gives no identity until a new one is fetched. The new token gives a new identity.
TEST(ObjectStorageCredentialsIdentity, GCSTokenRefreshChangesIdentity)
{
    auto provider = createTokenProvider("token_a");
    auto storage = createStorage(provider);
    const auto identity_a = getCredentialsIdentity(*storage);
    ASSERT_TRUE(identity_a);

    provider->SetNeedRefresh();
    EXPECT_FALSE(getCredentialsIdentity(*storage).has_value());

    /// The next request fetches the token.
    EXPECT_EQ(std::string_view(provider->getToken()), "refreshed_token");
    const auto refreshed_identity = getCredentialsIdentity(*storage);
    ASSERT_TRUE(refreshed_identity);
    EXPECT_NE(*refreshed_identity, *identity_a);
    EXPECT_EQ(*refreshed_identity, getCredentialsIdentity(*createStorage(createTokenProvider("refreshed_token"))));
}

/// An empty token does not authenticate, so it must not give the identity of all such readers.
TEST(ObjectStorageCredentialsIdentity, EmptyGCSTokenHasNoIdentity)
{
    auto storage = createStorage(createTokenProvider(""));
    EXPECT_FALSE(getCredentialsIdentity(*storage).has_value());
}

#endif
