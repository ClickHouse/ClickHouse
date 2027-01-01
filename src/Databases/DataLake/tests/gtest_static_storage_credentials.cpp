#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/DatabaseDataLakeStorageType.h>
#include <Databases/DataLake/StaticStorageCredentials.h>
#include <Common/SettingsChanges.h>
#include <gtest/gtest.h>

namespace DataLake::Test
{

namespace
{
DB::DatabaseDataLakeSettings makeSettingsWithChanges(const DB::SettingsChanges & changes)
{
    DB::DatabaseDataLakeSettings settings;
    settings.applyChanges(changes);
    return settings;
}
}

TEST(StaticStorageCredentialsTest, ReturnsS3CredentialsFromAwsSettings)
{
    DB::SettingsChanges changes;
    changes.emplace_back("aws_access_key_id", "gcs_hmac_access_key");
    changes.emplace_back("aws_secret_access_key", "gcs_hmac_secret_key");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::S3, settings);
    ASSERT_TRUE(credentials);

    const auto * keys = std::get_if<DB::AWSKeys>(&credentials->value);
    ASSERT_NE(keys, nullptr);
    EXPECT_EQ(keys->access_key_id, "gcs_hmac_access_key");
    EXPECT_EQ(keys->secret_access_key, "gcs_hmac_secret_key");
    EXPECT_EQ(keys->session_token, "");
}

TEST(StaticStorageCredentialsTest, ReturnsS3CredentialsFromStoragePrefixedSettings)
{
    DB::SettingsChanges changes;
    changes.emplace_back("storage_aws_access_key_id", "storage_access");
    changes.emplace_back("storage_aws_secret_access_key", "storage_secret");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::S3, settings);
    ASSERT_TRUE(credentials);

    const auto * keys = std::get_if<DB::AWSKeys>(&credentials->value);
    ASSERT_NE(keys, nullptr);
    EXPECT_EQ(keys->access_key_id, "storage_access");
    EXPECT_EQ(keys->secret_access_key, "storage_secret");
}

TEST(StaticStorageCredentialsTest, PrefersNonPrefixedSettingsWhenBothSet)
{
    DB::SettingsChanges changes;
    changes.emplace_back("aws_access_key_id", "preferred_access");
    changes.emplace_back("aws_secret_access_key", "preferred_secret");
    changes.emplace_back("storage_aws_access_key_id", "fallback_access");
    changes.emplace_back("storage_aws_secret_access_key", "fallback_secret");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::S3, settings);
    ASSERT_TRUE(credentials);

    const auto * keys = std::get_if<DB::AWSKeys>(&credentials->value);
    ASSERT_NE(keys, nullptr);
    EXPECT_EQ(keys->access_key_id, "preferred_access");
    EXPECT_EQ(keys->secret_access_key, "preferred_secret");
}

TEST(StaticStorageCredentialsTest, FallsBackToStoragePrefixedPairWhenAwsPairIsIncomplete)
{
    DB::SettingsChanges changes;
    changes.emplace_back("aws_access_key_id", "incomplete_access");
    changes.emplace_back("storage_aws_access_key_id", "storage_access");
    changes.emplace_back("storage_aws_secret_access_key", "storage_secret");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::S3, settings);
    ASSERT_TRUE(credentials);

    const auto * keys = std::get_if<DB::AWSKeys>(&credentials->value);
    ASSERT_NE(keys, nullptr);
    EXPECT_EQ(keys->access_key_id, "storage_access");
    EXPECT_EQ(keys->secret_access_key, "storage_secret");
}

TEST(StaticStorageCredentialsTest, ReturnsNothingWhenCredentialFieldsWouldBeMixedAcrossSettingNamespaces)
{
    DB::SettingsChanges changes;
    changes.emplace_back("aws_access_key_id", "catalog_access");
    changes.emplace_back("storage_aws_secret_access_key", "storage_secret");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::S3, settings);
    EXPECT_FALSE(credentials);
}

TEST(StaticStorageCredentialsTest, ReturnsNothingWhenSecretIsMissing)
{
    DB::SettingsChanges changes;
    changes.emplace_back("aws_access_key_id", "only_access");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::S3, settings);
    EXPECT_FALSE(credentials);
}

TEST(StaticStorageCredentialsTest, ReturnsNothingForNonS3Storage)
{
    DB::SettingsChanges changes;
    changes.emplace_back("aws_access_key_id", "access");
    changes.emplace_back("aws_secret_access_key", "secret");
    auto settings = makeSettingsWithChanges(changes);

    auto credentials = tryGetStaticStorageCredentials(DB::DatabaseDataLakeStorageType::Azure, settings);
    EXPECT_FALSE(credentials);
}

}
