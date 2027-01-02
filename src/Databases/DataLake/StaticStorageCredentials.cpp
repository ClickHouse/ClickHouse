#include <Databases/DataLake/StaticStorageCredentials.h>

namespace DB::DatabaseDataLakeSetting
{
    extern const DatabaseDataLakeSettingsString aws_access_key_id;
    extern const DatabaseDataLakeSettingsSecretString aws_secret_access_key;
    extern const DatabaseDataLakeSettingsString storage_aws_access_key_id;
    extern const DatabaseDataLakeSettingsSecretString storage_aws_secret_access_key;
}

namespace DataLake
{

namespace
{
std::optional<DB::StorageCredentials> tryMakeStaticS3Credentials(const String & access_key_id, std::string_view secret_access_key)
{
    if (access_key_id.empty() || secret_access_key.empty())
        return std::nullopt;

    return DB::StorageCredentials{
        DB::AWSKeys{.access_key_id = access_key_id, .secret_access_key = DB::SecretString(secret_access_key), .session_token = {}}};
}
}

std::optional<DB::StorageCredentials> tryGetStaticStorageCredentials(
    DB::DatabaseDataLakeStorageType storage_type,
    const DB::DatabaseDataLakeSettings & settings)
{
    if (storage_type != DB::DatabaseDataLakeStorageType::S3)
        return std::nullopt;

    if (auto credentials = tryMakeStaticS3Credentials(
            settings[DB::DatabaseDataLakeSetting::aws_access_key_id].value,
            settings[DB::DatabaseDataLakeSetting::aws_secret_access_key].value))
    {
        return credentials;
    }

    /// Keep backward compatibility with storage_* names, but do not mix the two setting namespaces.
    return tryMakeStaticS3Credentials(
        settings[DB::DatabaseDataLakeSetting::storage_aws_access_key_id].value,
        settings[DB::DatabaseDataLakeSetting::storage_aws_secret_access_key].value);
}

bool isOldStaticCredentialsSetting(std::string_view name)
{
    return name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::storage_aws_access_key_id)
        || name == DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::storage_aws_secret_access_key);
}

}

