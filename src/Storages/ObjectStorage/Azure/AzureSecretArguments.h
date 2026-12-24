#pragma once

#include <Interpreters/SecretArgumentsSpec.h>

#include <string_view>

namespace DB
{

/// `azureBlobStorage` and the Azure data lake table functions; `azureBlobStorageCluster` and the Azure data lake cluster ones.
SecretArgumentsSpec azureTableFunctionSecretArguments(bool is_cluster_function);
/// The `AzureBlobStorage` and `AzureQueue` table engines.
SecretArgumentsSpec azureTableEngineSecretArguments();
/// `BACKUP ... TO AzureBlobStorage(...)`.
SecretArgumentsSpec azureBackupSecretArguments();

/// Whether `key` is a `metadata.<name>` key of an Azure named collection, which sets user-defined blob metadata.
/// Shared by the validation of the collection and the masking of its overrides, so that both accept the same keys.
bool isAzureBlobMetadataKey(std::string_view key);

}
