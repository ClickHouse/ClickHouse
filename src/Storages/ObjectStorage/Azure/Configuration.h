#pragma once

#include "config.h"

#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <filesystem>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/Common.h>
#include <Common/SecretString.h>

namespace DB
{
class BackupFactory;

/// Constructs Azure connection parameters from individual components.
AzureBlobStorage::ConnectionParams getAzureConnectionParams(
    const String & connection_url,
    const String & container_name,
    const std::optional<String> & account_name,
    const std::optional<String> & account_key,
    const std::optional<String> & client_id,
    const std::optional<String> & tenant_id,
    ContextPtr context);

struct AzureStorageParsedArguments : private StorageParsedArguments
{
    using Path = StorageObjectStorageConfiguration::Path;
    friend class StorageAzureConfiguration;

    static constexpr auto max_number_of_arguments_with_structure = 10;
    static constexpr auto signatures_with_structure
        = " - connection_string, container_name, blobpath, structure \n"
          " - connection_string, container_name, blobpath, format, compression, structure \n"
          " - connection_string, container_name, blobpath, format, compression, partition_strategy, structure \n"
          " - connection_string, container_name, blobpath, format, compression, partition_strategy, partition_columns_in_data_file, "
          "structure \n"
          " - storage_account_url, container_name, blobpath, account_name, account_key, structure\n"
          " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, structure\n"
          " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy, "
          "structure\n"
          " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy, "
          "partition_columns_in_data_file, structure\n";

    /// All possible signatures for Azure engine without structure argument (for example for AzureBlobStorage table engine).
    static constexpr auto max_number_of_arguments_without_structure = max_number_of_arguments_with_structure - 1;
    static constexpr auto signatures_without_structure =
        " - connection_string, container_name, blobpath\n"
        " - connection_string, container_name, blobpath, format \n"
        " - connection_string, container_name, blobpath, format, compression \n"
        " - storage_account_url, container_name, blobpath, account_name, account_key\n"
        " - storage_account_url, container_name, blobpath, account_name, account_key, format\n"
        " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression\n"
        " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy\n"
        " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy, partition_columns_in_data_file\n";

    static constexpr std::string getSignatures(bool with_structure = true)
    {
        return with_structure ? signatures_with_structure : signatures_without_structure;
    }
    static constexpr size_t getMaxNumberOfArguments(bool with_structure = true)
    {
        return with_structure ? max_number_of_arguments_with_structure : max_number_of_arguments_without_structure;
    }

    void fillBlobsFromURLCommon(String & connection_url, const String & suffix, const String & full_suffix);

    /// Reads the credentials from `extra_credentials(...)`. The names and the values inside `maybe_credentials` are replaced with
    /// the literals they evaluate to (in a copy of the node if it is shared).
    static bool collectCredentials(ASTPtr & maybe_credentials, std::optional<String> & client_id, std::optional<String> & tenant_id, ContextPtr local_context);

    void fromNamedCollection(const NamedCollection & collection, ContextPtr context);
    void fromDisk(DiskPtr disk, ASTs & args, ContextPtr context, bool with_structure);
    void fromAST(ASTs & args, ContextPtr context, bool with_structure);
    void initializeForOneLake(
        ASTs & args,
        ContextPtr context,
        bool use_blob_endpoint);

    Path blob_path;
    AzureBlobStorage::ConnectionParams connection_params;
    /// The `version_id` argument: the version of the blob to read. Empty for the current version.
    String blob_version_id;
};

class StorageAzureConfiguration : public StorageObjectStorageConfiguration
{
    friend class BackupReaderAzureBlobStorage;
    friend class BackupWriterAzureBlobStorage;
    friend void registerBackupEngineAzureBlobStorage(BackupFactory & factory);
    friend class StorageAzureConfigurationFriend;

public:
    static constexpr auto type = ObjectStorageType::Azure;
    static constexpr auto type_name = "azure";
    static constexpr auto engine_name = "Azure";
    /// All possible signatures for Azure engine with structure argument (for example for azureBlobStorage table function).

    StorageAzureConfiguration() = default;

    ObjectStorageType getType() const override { return type; }
    std::string getTypeName() const override { return type_name; }
    std::string getEngineName() const override { return engine_name; }
    SecretArgumentsSpec getSecretArgumentsSpec() const override;

    Path getRawPath() const override { return blob_path; }
    void setRawPath(const Path & path) override { blob_path = path; }
    String getRawURI() const override;
    String getURIForAccessCheck(const String & write_path) const override;

    String getNamespace() const override { return connection_params.getContainer(); }

    std::string getMetadataLocationURI() const override;
    String getDataSourceDescription() const override { return std::filesystem::path(connection_params.getConnectionURLWithoutQuery()) / connection_params.getContainer(); }
    StorageObjectStorageQuerySettings getQuerySettings(const ContextPtr &) const override;

    String getContainer() const { return connection_params.getContainer(); }
    String getConnectionURLWithoutQuery() const
    {
        return getSasKey().empty() ? connection_params.getConnectionURLWithoutQuery() : connection_params.endpoint.storage_account_url;
    }
    String getAccountName() const { return connection_params.endpoint.account_name; }
    String getAccountKey() const { return connection_params.endpoint.account_key; }
    String getSasKey() const { return connection_params.endpoint.sas_auth; }
    /// The version of the blob that is read (the `version_id` argument), or an empty string for the current version.
    const String & getBlobVersionId() const { return blob_version_id; }

    void check(ContextPtr context) override;

    ObjectStoragePtr createObjectStorage(ContextPtr context, bool is_readonly, CredentialsConfigurationCallback refresh_credentials_callback) override;

    void addStructureAndFormatToArgsIfNeeded(
        ASTs & args,
        const String & structure_,
        const String & format_,
        ContextPtr context,
        bool with_structure) override;

    void setInitializationAsOneLake(
        const String & client_id_,
        std::string_view client_secret_,
        const String & tenant_id_,
        std::string_view access_token_,
        AzureBlobStorage::TokenProviderCredential::TokenProvider access_token_provider_,
        bool use_blob_endpoint_)
    {
        onelake_client_id = client_id_;
        onelake_client_secret = client_secret_;
        onelake_tenant_id = tenant_id_;
        onelake_access_token = access_token_;
        onelake_access_token_provider = std::move(access_token_provider_);
        onelake_use_blob_endpoint = use_blob_endpoint_;
        is_onelake = true;
    }

protected:
    const Paths & getPathsImpl() const override TSA_REQUIRES_SHARED(paths_mutex) { return blobs_paths; }
    void setPathsImpl(const Paths & paths) override TSA_REQUIRES(paths_mutex) { blobs_paths = paths; }

    void fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure) override;
private:
    void fromNamedCollection(const NamedCollection & collection, ContextPtr context) override;
    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override;
    ASTPtr extractExtraCredentials(ASTs & args);

    Path blob_path;
    Paths blobs_paths TSA_GUARDED_BY(paths_mutex);
    AzureBlobStorage::ConnectionParams connection_params;
    String blob_version_id;
    DiskPtr disk;

    String onelake_client_id;
    SecretString onelake_client_secret;
    String onelake_tenant_id;
    SecretString onelake_access_token;
    /// Set in refresh-token mode: yields a currently valid access token (renewed by the
    /// catalog client with the Entra ID refresh token) for every storage request.
    AzureBlobStorage::TokenProviderCredential::TokenProvider onelake_access_token_provider;
    bool onelake_use_blob_endpoint = true;
    bool is_onelake = false;

    void initializeFromParsedArguments(const AzureStorageParsedArguments & parsed_arguments);
};
}

#endif
