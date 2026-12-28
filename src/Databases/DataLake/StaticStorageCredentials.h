#pragma once

#include <memory>
#include <string_view>

#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/DatabaseDataLakeStorageType.h>
#include <Databases/DataLake/StorageCredentials.h>

namespace DataLake
{

/// Returns static credentials from DatabaseDataLake settings for a storage type.
/// Returns nullptr when settings do not provide a complete credential pair for this storage.
std::shared_ptr<IStorageCredentials> tryGetStaticStorageCredentials(
    DB::DatabaseDataLakeStorageType storage_type,
    const DB::DatabaseDataLakeSettings & settings);

/// Whether `name` is `storage_aws_access_key_id` or `storage_aws_secret_access_key`: the old names of the static S3
/// credentials that `tryGetStaticStorageCredentials` also reads. Only the database uses them, not its tables.
bool isOldStaticCredentialsSetting(std::string_view name);

}
