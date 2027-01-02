#pragma once

#include "config.h"

#if USE_AWS_S3
#include <IO/S3Settings.h>
#include <Storages/ObjectStorage/Common.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#if CLICKHOUSE_CLOUD
#include <Storages/ObjectStorage/S3/Serde.h>
#endif
#include <Parsers/IAST_fwd.h>
#include <Common/SecretString.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <span>
#include <string_view>

namespace DB
{

struct Settings;

struct S3StorageParsedArguments : private StorageParsedArguments
{
    friend class StorageS3Configuration;
    static constexpr auto max_number_of_arguments_with_structure = 10;
    static constexpr auto signatures_with_structure
        = " - url\n"
          " - url, NOSIGN\n"
          " - url, format\n"
          " - url, NOSIGN, format\n"
          " - url, format, structure\n"
          " - url, NOSIGN, format, structure\n"
          " - url, format, structure, compression_method\n"
          " - url, NOSIGN, format, structure, compression_method\n"
          " - url, access_key_id, secret_access_key, format, structure\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure\n"
          " - url, access_key_id, secret_access_key, format, structure, compression_method\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure, compression_method\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure, partition_strategy\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure, compression_method, partition_strategy\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure, partition_strategy, "
          "partition_columnns_in_data_file\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure, compression_method, partition_strategy, "
          "partition_columnns_in_data_file\n"
          " - url, access_key_id, secret_access_key, session_token, format, structure, compression_method, partition_strategy, "
          "partition_columnns_in_data_file, storage_class_name\n"
          "All signatures supports optional headers (specified as `headers('name'='value', 'name2'='value2')`)";

    static constexpr auto max_number_of_arguments_without_structure = max_number_of_arguments_with_structure - 1;
    /// All possible signatures for S3 storage without structure argument (for example for S3 table engine).
    static constexpr auto signatures_without_structure
        = " - url\n"
          " - url, NOSIGN\n"
          " - url, format\n"
          " - url, NOSIGN, format\n"
          " - url, format, compression_method\n"
          " - url, NOSIGN, format, compression_method\n"
          " - url, access_key_id, secret_access_key\n"
          " - url, access_key_id, secret_access_key, session_token\n"
          " - url, access_key_id, secret_access_key, format\n"
          " - url, access_key_id, secret_access_key, session_token, format\n"
          " - url, access_key_id, secret_access_key, format, compression_method\n"
          " - url, access_key_id, secret_access_key, session_token, format, compression_method\n"
          " - url, access_key_id, secret_access_key, session_token, format, compression_method, partition_strategy\n"
          " - url, access_key_id, secret_access_key, session_token, format, compression_method, partition_strategy, "
          "partition_columnns_in_data_file\n"
          "All signatures supports optional headers (specified as `headers('name'='value', 'name2'='value2')`)";

    static constexpr std::string getSignatures(bool with_structure = true)
    {
        return with_structure ? signatures_with_structure : signatures_without_structure;
    }

    static constexpr size_t getMaxNumberOfArguments(bool with_structure = true)
    {
        return with_structure ? max_number_of_arguments_with_structure : max_number_of_arguments_without_structure;
    }

    /// Reads the credentials from `extra_credentials(...)`. The names and the values inside `maybe_credentials` are replaced with
    /// the literals they evaluate to (in a copy of the node if it is shared).
    static bool collectCredentials(ASTPtr & maybe_credentials, S3::S3AuthSettings & auth_settings_, ContextPtr local_context);


    S3::URI url;
    std::unique_ptr<S3Settings> s3_settings;
    std::map<String, String> explicit_request_settings;
    std::unique_ptr<S3Capabilities> s3_capabilities;
    HTTPHeaderEntries headers_from_ast;
    String path_suffix;

    /// Set by the native GCS configuration (`StorageGCSConfiguration`): a URL on the virtual-hosted form
    /// of the default GCS host, `https://<bucket>.storage.googleapis.com/<key>`, takes the bucket from the
    /// host and the key from the whole path. The generic `S3::URI` parser does not know this host and would
    /// take the first path component as the bucket (and validate it as one). The host is compared case-insensitively,
    /// and the bucket is validated by the GCS naming rules rather than the S3 ones.
    bool recognize_gcs_virtual_hosted_urls = false;

    /// Key-value arguments that a derived configuration reads itself after `fromAST`, accepted on top of the `s3` ones.
    std::span<const std::string_view> extra_key_value_argument_names;

    /// `endpoint_settings_url` receives the URL to select the `<s3>` endpoint section by: the URL as written (after
    /// `url_scheme_mappers`), even when the bucket and the key were taken from a rewritten form of it.
    S3::URI parseURI(const String & url_str, const Settings & settings, String & endpoint_settings_url) const;

public:
    void fromNamedCollection(const NamedCollection & collection, ContextPtr context);
    void fromDisk(const DiskPtr & disk, ASTs & args, ContextPtr context, bool with_structure);
    void fromAST(ASTs & args, ContextPtr context, bool with_structure, bool is_replayed_definition);
    S3StorageParsedArguments() = default;
};


class StorageS3Configuration : public StorageObjectStorageConfiguration
{
public:
    static constexpr auto type = ObjectStorageType::S3;
    static constexpr auto type_name = "s3";
    static constexpr auto namespace_name = "bucket";
    /// All possible signatures for S3 storage with structure argument (for example for s3 table function).

    StorageS3Configuration() = default;

    void setInitializationAsBigLake(
        const String & client_id_, std::string_view client_secret_, std::string_view refresh_token_, std::string_view service_account_key_)
    {
        biglake_adc_client_id = client_id_;
        biglake_adc_client_secret = client_secret_;
        biglake_adc_refresh_token = refresh_token_;
        biglake_service_account_key = service_account_key_;
    }

    [[nodiscard]] ObjectStorageType getType() const override { return type; }

    [[nodiscard]] std::string getTypeName() const override { return type_name; }
    [[nodiscard]] std::string getEngineName() const override { return url.storage_name; }
    [[nodiscard]] bool isURLUserInfoIgnored() const override { return url.user_info_ignored; }
    [[nodiscard]] SecretArgumentsSpec getSecretArgumentsSpec() const override;
    [[nodiscard]] std::string getNamespaceType() const override { return namespace_name; }

    [[nodiscard]] bool supportsFullyQualifiedPaths() const override { return isDataLakeConfiguration(); }

    [[nodiscard]] const S3::S3AuthSettings & getAuthSettings() const { return s3_settings->auth_settings; }

    [[nodiscard]] std::map<String, String> getExplicitRequestSettings() const override { return explicit_request_settings; }

    [[nodiscard]] Path getRawPath() const override { return url.key; }
    void setRawPath(const Path & path) override { url.key = path.path; }
    [[nodiscard]] String getRawURI() const override { return String(std::string_view(url.uri_str)); }

    [[nodiscard]] String getNamespace() const override { return url.bucket; }
    [[nodiscard]] String getDataSourceDescription() const override;
    [[nodiscard]] String getDataSourceDescriptionForNamespace(const String & object_namespace) const override;
    [[nodiscard]] StorageObjectStorageQuerySettings getQuerySettings(const ContextPtr &) const override;

    [[nodiscard]] bool isArchive() const override { return url.archive_pattern.has_value(); }
    [[nodiscard]] std::string getPathInArchive() const override;

    void check(ContextPtr context) override;
    void checkHeaders(ContextPtr context, IObjectStorage & object_storage) const override;
    void validateNamespace(const String & name) const override;
    [[nodiscard]] bool isStaticConfiguration() const override { return static_configuration; }

    ObjectStoragePtr createObjectStorage(ContextPtr context, bool is_readonly, StorageCredentialsProviderPtr credentials_provider) override;

    void addStructureAndFormatToArgsIfNeeded(
        ASTs & args,
        const String & structure,
        const String & format,
        ContextPtr context,
        bool with_structure) override;

    static bool collectCredentials(ASTPtr maybe_credentials, S3::S3AuthSettings & auth_settings_, ContextPtr local_context);

    S3::URI url;


    Paths keys TSA_GUARDED_BY(paths_mutex);

    std::unique_ptr<S3Settings> s3_settings;
    std::map<String, String> explicit_request_settings;
    std::unique_ptr<S3Capabilities> s3_capabilities;

    HTTPHeaderEntries headers_from_ast; /// Headers from ast is a part of static configuration.
    /// If s3 configuration was passed from ast, then it is static.
    /// If from config - it can be changed with config reload.
    bool static_configuration = true;

    String biglake_adc_client_id;
    SecretString biglake_adc_client_secret;
    SecretString biglake_adc_refresh_token;
    SecretString biglake_service_account_key;

protected:
    /// See `S3StorageParsedArguments::recognize_gcs_virtual_hosted_urls`.
    bool recognize_gcs_virtual_hosted_urls = false;
    /// See `S3StorageParsedArguments::extra_key_value_argument_names`.
    std::span<const std::string_view> extra_key_value_argument_names;

    const Paths & getPathsImpl() const override TSA_REQUIRES_SHARED(paths_mutex) { return keys; }
    void setPathsImpl(const Paths & paths) override TSA_REQUIRES(paths_mutex)
    {
        keys = paths;
    }

    void fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure) override;

    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override;

    void fromNamedCollection(const NamedCollection & collection, ContextPtr context) override;

private:
    void initializeFromParsedArguments(S3StorageParsedArguments && parsed_arguments);
};
}

#endif
