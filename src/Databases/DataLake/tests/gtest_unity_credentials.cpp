#include "config.h"

#if USE_PARQUET

#include <Databases/DataLake/UnityCatalogUtils.h>
#include <Poco/JSON/Parser.h>
#include <gtest/gtest.h>

namespace DataLake::Test
{

namespace
{

/// `expiration` is a part of the response, which follows the credentials.
std::optional<DB::StorageCredentials> parseResponse(const String & expiration, StorageType storage_type = StorageType::S3)
{
    Poco::JSON::Parser parser;
    const auto json = parser.parse(
        R"({"aws_temp_credentials":{"access_key_id":"id","secret_access_key":"secret","session_token":"token"},)"
        R"("azure_user_delegation_sas":{"sas_token":"sas"})"
        + expiration + "}");
    return parseUnityStorageCredentials(json.extract<Poco::JSON::Object::Ptr>(), storage_type);
}

}

TEST(UnityCredentials, ExpirationTime)
{
    const std::chrono::system_clock::time_point expected{std::chrono::milliseconds(1800000000123)};
    for (const auto storage_type : {StorageType::S3, StorageType::Azure})
    {
        const auto credentials = parseResponse(R"(,"expiration_time":1800000000123)", storage_type);
        ASSERT_TRUE(credentials);
        EXPECT_EQ(credentials->expires_at, expected);
    }
}

TEST(UnityCredentials, MissingOrInvalidExpirationTimeIsIgnored)
{
    for (const auto * expiration :
         {"",
          R"(,"expiration_time":null)",
          R"(,"expiration_time":0)",
          R"(,"expiration_time":-1)",
          R"(,"expiration_time":9223372036854775807)",
          R"(,"expiration_time":"soon")"})
    {
        SCOPED_TRACE(expiration);
        const auto credentials = parseResponse(expiration);
        ASSERT_TRUE(credentials);
        EXPECT_EQ(std::get<DB::AWSKeys>(credentials->value).access_key_id, "id");
        EXPECT_FALSE(credentials->expires_at);
    }
}

}

#endif
