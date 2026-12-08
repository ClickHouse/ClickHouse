#pragma once

#include <memory>

#include <Databases/DataLake/DatabaseDataLakeStorageType.h>

namespace DB
{

struct DatabaseDataLakeSettings;

}

namespace DataLake
{

class IStorageCredentials;

}


namespace DataLake
{

/// Returns static credentials from DatabaseDataLake settings for a storage type.
/// Returns nullptr when settings do not provide a complete credential pair for this storage.
std::shared_ptr<IStorageCredentials> tryGetStaticStorageCredentials(
    DB::DatabaseDataLakeStorageType storage_type,
    const DB::DatabaseDataLakeSettings & settings);

}
