#pragma once

#include <Databases/DataLake/StorageCredentials.h>

#include <memory>

namespace DB
{
class NamedCollection;
}

namespace DataLake
{

/// The storage credentials of an S3 named collection: the access key with the secret, and the session token if there is one.
/// The tables get them as engine arguments, so the keys of the collection that authenticate in another way cannot be applied.
/// They are refused with `BAD_ARGUMENTS`, because they would be ignored silently otherwise.
std::shared_ptr<S3Credentials> getS3CredentialsFromNamedCollection(const DB::NamedCollection & collection);

/// The same for the collection with the given name, as it is now. A key of the collection that is changed
/// later applies to the next call. Does not check the access of the user to the collection.
std::shared_ptr<S3Credentials> getS3CredentialsFromNamedCollection(const String & collection_name);

}
