#pragma once

#include <Databases/DataLake/StorageCredentials.h>

#include <functional>
#include <memory>

namespace Aws::Auth
{
class AWSCredentialsProvider;
}

namespace DataLake
{

/// `Aws::Auth::AWSCredentialsProvider` is only declared here, because catalogs are also built without S3.
using CredentialsProviderPtr = std::shared_ptr<Aws::Auth::AWSCredentialsProvider>;

/// The provider of the credentials that a catalog vends for an S3 or GCS table. It starts with `initial_credentials` and calls
/// `fetch` for new ones after the storage rejects them. `fetch` may return `nullptr` if the catalog has none.
/// Returns `nullptr` if `initial_credentials` are empty or are for another storage.
CredentialsProviderPtr makeCredentialsProvider(
    const std::shared_ptr<IStorageCredentials> & initial_credentials, std::function<std::shared_ptr<IStorageCredentials>()> fetch);

}
