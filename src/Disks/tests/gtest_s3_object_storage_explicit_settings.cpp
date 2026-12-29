#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3


#include <Poco/Util/XMLConfiguration.h>

#include <Common/Config/ConfigHelper.h>
#include <Common/RemoteHostFilter.h>
#include <Common/tests/gtest_global_context.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <IO/S3/Client.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/RefreshableCredentialsProvider.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3/URI.h>
#include <IO/S3RequestSettings.h>
#include <IO/S3Settings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Interpreters/Context.h>

namespace DB::S3RequestSetting
{
    extern const S3RequestSettingsString upload_checksum_algorithm;
    extern const S3RequestSettingsString delete_checksum_algorithm;
    extern const S3RequestSettingsUInt64 max_part_number;
}

namespace DB::ErrorCodes
{
    extern const int INVALID_SETTING_VALUE;
}

using namespace DB;

namespace
{

constexpr auto endpoint_config = R"(
<clickhouse>
    <s3>
        <test_endpoint>
            <endpoint>http://localhost:11111/test/explicit_settings</endpoint>
            <upload_checksum_algorithm>MD5</upload_checksum_algorithm>
            <delete_checksum_algorithm>MD5</delete_checksum_algorithm>
        </test_endpoint>
    </s3>
</clickhouse>
)";

std::unique_ptr<S3::Client> createClient(const S3::URI & uri)
{
    RemoteHostFilter remote_host_filter;
    S3::PocoHTTPClientConfiguration client_configuration = S3::ClientFactory::instance().createClientConfiguration(
        "us-east-1",
        remote_host_filter,
        /* s3_max_redirects= */ 0,
        S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error= */ false,
        /* s3_slow_all_threads_after_retryable_error= */ false,
        /* enable_s3_requests_logging= */ false,
        /* group= */ HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name= */ {},
        /* request_throttler= */ {},
        uri.uri.getScheme());
    client_configuration.endpointOverride = uri.endpoint;

    S3::ClientSettings client_settings{
        .use_virtual_addressing = uri.is_virtual_hosted_style,
        .gcs_issue_compose_request = false,
        .is_s3express_bucket = false,
    };
    return S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        "ACCESS_KEY_ID",
        "SECRET_ACCESS_KEY",
        /* server_side_encryption_customer_key_base64= */ "",
        {},
        {},
        S3::CredentialsConfiguration{.use_environment_credentials = false, .use_insecure_imds_request = false});
}

S3Settings applyNewSettings(const std::map<String, String> & explicit_request_settings)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = ConfigHelper::createFromXMLString(endpoint_config);

    auto context = getContext().context;
    context->setConfig(config);
    /// The endpoint settings are loaded once and cached, so reload them if another test loaded them first.
    context->getStorageS3Settings();
    context->updateStorageConfiguration(*config);

    S3::URI uri("http://localhost:11111/test/explicit_settings/data.csv");
    S3ObjectStorage storage(
        createClient(uri),
        std::make_unique<S3Settings>(),
        uri,
        S3Capabilities{},
        /* key_generator_= */ nullptr,
        "StorageS3",
        /* for_disk_s3_= */ false,
        /* credentials_refresh_callback_= */ S3ObjectStorage::S3CredentialsRefreshCallback{},
        context->shouldRestrictUserQueryS3Credentials());

    IObjectStorage::ApplyNewSettingsOptions options{.allow_client_change = false};
    options.explicit_request_settings = explicit_request_settings;
    storage.applyNewSettings(context->getConfigRefSlow(), "s3.", context, options);

    return storage.getS3Settings();
}

}

/// The checksum algorithms of an endpoint are applied on every settings refresh, so the arguments of the storage
/// definition have to be re-applied on top of them.
TEST(S3ObjectStorage, ExplicitRequestSettingsOverrideEndpoint)
{
    auto settings = applyNewSettings({{"upload_checksum_algorithm", "sha256"}, {"delete_checksum_algorithm", "crc32"}});
    EXPECT_EQ(settings.request_settings[S3RequestSetting::upload_checksum_algorithm].value, "SHA256");
    EXPECT_EQ(settings.request_settings[S3RequestSetting::delete_checksum_algorithm].value, "CRC32");
}

TEST(S3ObjectStorage, EndpointSettingsApplyWithoutExplicitSettings)
{
    auto settings = applyNewSettings({});
    EXPECT_EQ(settings.request_settings[S3RequestSetting::upload_checksum_algorithm].value, "MD5");
    EXPECT_EQ(settings.request_settings[S3RequestSetting::delete_checksum_algorithm].value, "MD5");
}

/// The client is rebuilt on a change of the settings, and has to keep the source of new credentials.
TEST(S3ObjectStorage, RebuiltClientKeepsCredentialsProvider)
{
    auto context = getContext().context;
    S3::URI uri("http://localhost:11111/test/explicit_settings/data.csv");
    auto provider = std::make_shared<S3::RefreshableCredentialsProvider>(
        Aws::Auth::AWSCredentials("key", "secret", "token"), [] { return std::nullopt; });
    S3ObjectStorage storage(
        createClient(uri),
        std::make_unique<S3Settings>(),
        uri,
        S3Capabilities{},
        /* key_generator_= */ nullptr,
        "StorageS3",
        /* for_disk_s3_= */ false,
        /* credentials_refresh_callback_= */ S3ObjectStorage::S3CredentialsRefreshCallback{},
        context->shouldRestrictUserQueryS3Credentials(),
        provider);

    storage.applyNewSettings(context->getConfigRefSlow(), "s3.", context, IObjectStorage::ApplyNewSettingsOptions{.force_client_rebuild = true});
    EXPECT_EQ(storage.getS3StorageClient()->getCredentialsProvider(), provider);
}

/// The stored settings of a table are not validated, so a write without a query context validates them itself.
TEST(S3ObjectStorage, WriteWithoutQueryContextValidatesStoredSettings)
{
    auto context = getContext().context;
    S3::URI uri("http://localhost:11111/test/explicit_settings/data.csv");
    auto stored_settings = std::make_unique<S3Settings>();
    stored_settings->request_settings[S3RequestSetting::max_part_number] = 0;
    S3ObjectStorage storage(
        createClient(uri),
        std::move(stored_settings),
        uri,
        S3Capabilities{},
        /* key_generator_= */ nullptr,
        "StorageS3",
        /* for_disk_s3_= */ false,
        /* credentials_refresh_callback_= */ S3ObjectStorage::S3CredentialsRefreshCallback{},
        context->shouldRestrictUserQueryS3Credentials());

    try
    {
        auto buffer = storage.writeObject(StoredObject("data.csv"), WriteMode::Rewrite);
        buffer->cancel();
        FAIL() << "writeObject accepted a zero max_part_number";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INVALID_SETTING_VALUE) << e.message();
        EXPECT_NE(e.message().find("max_part_number"), std::string::npos) << e.message();
    }
}

#endif
