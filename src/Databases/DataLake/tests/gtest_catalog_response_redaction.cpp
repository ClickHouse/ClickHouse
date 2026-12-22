#include <gtest/gtest.h>

#include <Databases/DataLake/CatalogResponseRedaction.h>

#include <string>

using DataLake::isSecretCatalogPropertyName;
using DataLake::redactCatalogResponseForLog;

namespace
{

bool contains(const std::string & haystack, const std::string & needle)
{
    return haystack.contains(needle);
}

}

TEST(CatalogResponseRedaction, SecretPropertyNames)
{
    EXPECT_TRUE(isSecretCatalogPropertyName("s3.secret-access-key"));
    EXPECT_TRUE(isSecretCatalogPropertyName("s3.session-token"));
    EXPECT_TRUE(isSecretCatalogPropertyName("s3.access-key-id"));
    EXPECT_TRUE(isSecretCatalogPropertyName("gcs.oauth2.token"));
    EXPECT_TRUE(isSecretCatalogPropertyName("adls.sas-token.myaccount"));
    EXPECT_TRUE(isSecretCatalogPropertyName("token"));
    EXPECT_TRUE(isSecretCatalogPropertyName("credential"));
    EXPECT_TRUE(isSecretCatalogPropertyName("S3.Secret-Access-Key"));
    EXPECT_TRUE(isSecretCatalogPropertyName("adls.auth.shared-key.account.key"));
    EXPECT_TRUE(isSecretCatalogPropertyName("adls.connection-string.myaccount"));
    EXPECT_TRUE(isSecretCatalogPropertyName("s3.sse.key"));

    EXPECT_FALSE(isSecretCatalogPropertyName("s3.endpoint"));
    EXPECT_FALSE(isSecretCatalogPropertyName("s3.region"));
    EXPECT_FALSE(isSecretCatalogPropertyName("location"));
    EXPECT_FALSE(isSecretCatalogPropertyName("metadata-location"));
    EXPECT_FALSE(isSecretCatalogPropertyName("snapshot-loading-mode"));
    EXPECT_FALSE(isSecretCatalogPropertyName("adls.auth.shared-key.account.name"));
    EXPECT_FALSE(isSecretCatalogPropertyName("s3.sse.type"));
}

TEST(CatalogResponseRedaction, HidesVendedCredentialsAndKeepsTheRest)
{
    const std::string response = R"({"metadata-location":"s3://bucket/t/metadata/v1.metadata.json",)"
                                 R"("metadata":{"location":"s3://bucket/t","format-version":2},)"
                                 R"("config":{"s3.access-key-id":"FAKE_ID","s3.secret-access-key":"FAKE_SECRET",)"
                                 R"("s3.session-token":"FAKE_SESSION","s3.endpoint":"https://s3.example"}})";

    const auto redacted = redactCatalogResponseForLog(response);
    EXPECT_FALSE(contains(redacted, "FAKE_ID")) << redacted;
    EXPECT_FALSE(contains(redacted, "FAKE_SECRET")) << redacted;
    EXPECT_FALSE(contains(redacted, "FAKE_SESSION")) << redacted;
    EXPECT_TRUE(contains(redacted, "[HIDDEN]")) << redacted;
    EXPECT_TRUE(contains(redacted, "s3.secret-access-key")) << redacted;
    /// Poco escapes slashes when it writes JSON.
    EXPECT_TRUE(contains(redacted, R"(https:\/\/s3.example)")) << redacted;
    EXPECT_TRUE(contains(redacted, R"(s3:\/\/bucket\/t\/metadata\/v1.metadata.json)")) << redacted;
    EXPECT_TRUE(contains(redacted, "\"format-version\":2")) << redacted;
}

TEST(CatalogResponseRedaction, HidesSecretsAtAnyDepth)
{
    const std::string response = R"({"tables":[{"name":"t","properties":{"nested":[{"s3.secret-access-key":"FAKE_NESTED_SECRET",)"
                                 R"("adls.sas-token.acct":"FAKE_SAS","s3.region":"us-east-1"}]}}],)"
                                 R"("defaults":{"gcs.oauth2.token":"FAKE_GCS_TOKEN"}})";

    const auto redacted = redactCatalogResponseForLog(response);
    EXPECT_FALSE(contains(redacted, "FAKE_NESTED_SECRET")) << redacted;
    EXPECT_FALSE(contains(redacted, "FAKE_SAS")) << redacted;
    EXPECT_FALSE(contains(redacted, "FAKE_GCS_TOKEN")) << redacted;
    EXPECT_TRUE(contains(redacted, "us-east-1")) << redacted;
    EXPECT_TRUE(contains(redacted, "\"name\":\"t\"")) << redacted;
}

TEST(CatalogResponseRedaction, HidesStorageCredentialsWhole)
{
    /// `storage-credentials` (an array of prefix/config objects) matches as a whole, so nothing in it is logged.
    const std::string response = R"({"storage-credentials":[{"prefix":"s3://bucket/a","config":{"s3.secret-access-key":"FAKE_SC"}}]})";
    const auto redacted = redactCatalogResponseForLog(response);
    EXPECT_FALSE(contains(redacted, "FAKE_SC")) << redacted;
    EXPECT_EQ(redacted, R"({"storage-credentials":"[HIDDEN]"})");
}

TEST(CatalogResponseRedaction, HidesASecretWhoseValueIsAnObject)
{
    const auto redacted = redactCatalogResponseForLog(R"({"credential":{"key":"FAKE_INNER"}})");
    EXPECT_FALSE(contains(redacted, "FAKE_INNER")) << redacted;
    EXPECT_TRUE(contains(redacted, "[HIDDEN]")) << redacted;
}

TEST(CatalogResponseRedaction, InvalidJSONIsNeverEchoed)
{
    const std::string response = R"({"config":{"s3.secret-access-key":"FAKE_TRUNCATED)";
    const auto redacted = redactCatalogResponseForLog(response);
    EXPECT_FALSE(contains(redacted, "FAKE_TRUNCATED")) << redacted;
    EXPECT_TRUE(contains(redacted, std::to_string(response.size()) + " bytes")) << redacted;
}

TEST(CatalogResponseRedaction, ArraysAndEmptyObjects)
{
    EXPECT_EQ(redactCatalogResponseForLog("{}"), "{}");
    EXPECT_EQ(redactCatalogResponseForLog("[]"), "[]");
    const auto redacted = redactCatalogResponseForLog(R"([{"token":"FAKE_ARRAY_TOKEN"},1,"text"])");
    EXPECT_FALSE(contains(redacted, "FAKE_ARRAY_TOKEN")) << redacted;
    EXPECT_TRUE(contains(redacted, "\"text\"")) << redacted;
}
