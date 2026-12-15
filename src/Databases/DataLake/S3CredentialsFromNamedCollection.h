#pragma once

#include <Databases/DataLake/DatabaseDataLakeStorageType.h>
#include <Databases/DataLake/StorageCredentials.h>
#include <Interpreters/Context_fwd.h>
#include <Common/NamedCollections/NamedCollections_fwd.h>

#include <string_view>

namespace DataLake
{

/// For a database that was authorized when it was created. Its readers need no grants on the collection.
DB::NamedCollectionPtr getStorageCredentialsCollection(const String & collection_name);

void checkS3StorageType(const String & collection_name, DB::DatabaseDataLakeStorageType type);

/// Check the destination and extract the keys from the same snapshot. Only DDL checks the user's privileges.
S3Credentials getS3CredentialsFromNamedCollection(
    const DB::NamedCollection & collection, std::string_view storage_endpoint, const DB::ContextPtr & ddl_context = {});

/// Keep the keys named. The positional S3 parser can interpret an access key as `NOSIGN` or a format
/// and a session token as a format, and even report the secret as an unknown format.
void addNamedCollectionCredentialsToEngineArgs(const S3Credentials & credentials, DB::ASTs & args);

}
