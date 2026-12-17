#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/FormatFactorySettings.h>
#include <Disks/DiskFromAST.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/StaticStorageCredentials.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Common/Exception.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_SETTING;
    extern const int LOGICAL_ERROR;
}

#define DATABASE_ICEBERG_RELATED_SETTINGS(DECLARE, ALIAS) \
    DECLARE(DatabaseDataLakeCatalogType, catalog_type, DatabaseDataLakeCatalogType::NONE, "Catalog type", 0) \
    DECLARE(SecretString, catalog_credential, "", "", 0) \
    DECLARE(Bool, use_unity_catalog_v2, true, "Use the new Unity catalog implementation, which serves both Delta Lake and Iceberg tables. Only for catalog_type = 'unity'", 0) \
    DECLARE(Bool, vended_credentials, true, "Use vended credentials (storage credentials) from catalog", 0) \
    DECLARE(String, auth_scope, "PRINCIPAL_ROLE:ALL", "Authorization scope for client credentials or token exchange", 0) \
    DECLARE(String, oauth_server_uri, "", "OAuth server uri", 0) \
    DECLARE(Bool, oauth_server_use_request_body, true, "Put parameters into request body or query params", 0) \
    DECLARE(String, warehouse, "", "Warehouse name inside the catalog", 0) \
    DECLARE(SecretString, auth_header, "", "Authorization header of format 'Authorization: <scheme> <auth_info>'", 0) \
    DECLARE(SecretString, bearer_token_endpoint, "", "HTTP(S) endpoint returning a JWT bearer token on GET for REST catalog authentication. Tokens are refreshed using their `exp` claim. Requires `s3_allow_server_credentials_in_user_queries` and the server-side `iceberg_bearer_token_host` allow-list. Cannot be combined with other catalog authentication settings", 0) \
    DECLARE(SecretString, bearer_token_header, "", "Optional header of format 'HeaderName: HeaderValue' sent only to `bearer_token_endpoint`, for example 'Metadata-Flavor: Google'", 0) \
    DECLARE(String, bearer_token_response_format, "raw", "Response format of `bearer_token_endpoint`: `raw` means the HTTP body is the token; `json` extracts a string using `bearer_token_response_field`", 0) \
    DECLARE(String, bearer_token_response_field, "access_token", "Field containing the token when `bearer_token_response_format = 'json'`. Supports dot-separated nested object fields, for example `data.token`. Ignored for `raw` responses", 0) \
    DECLARE(String, aws_access_key_id, "", "AWS access key id used to connect to the Glue catalog, and forwarded as a static S3 storage credential for non-Glue DataLakeCatalog table reads when vended_credentials = false", 0) \
    DECLARE(SecretString, aws_secret_access_key, "", "AWS secret access key used to connect to the Glue catalog, and forwarded as a static S3 storage credential for non-Glue DataLakeCatalog table reads when vended_credentials = false", 0) \
    DECLARE(String, region, "", "Region for Glue catalog", 0) \
    DECLARE(String, aws_role_arn, "", "ARN of the IAM role to assume for AWS/Glue access. When set, ClickHouse uses AWS STS `AssumeRole` with base credentials from `aws_access_key_id` and `aws_secret_access_key` when both are provided, or from the default AWS credential chain otherwise (the role must trust the identity the server runs under)", 0) \
    DECLARE(String, aws_role_session_name, "", "Session name used for the AWS STS `AssumeRole` call. Optional; defaults to `ClickHouseSession`", 0) \
    DECLARE(String, aws_external_id, "", "External ID passed to AWS STS `AssumeRole`, matching the `sts:ExternalId` condition on the role's trust policy. Use this when the role is owned by a third party, such as ClickHouse Cloud", 0) \
    DECLARE(String, storage_endpoint, "", "Object storage endpoint", 0) \
    DECLARE(S3UriStyle, storage_uri_style, S3UriStyle::AUTO, "URL style used when constructing object storage URLs from catalog-provided table locations. Use 'virtual_hosted' when the object storage server requires the bucket in the hostname (e.g. https://bucket.endpoint.com/path/)", 0) \
    DECLARE(String, onelake_tenant_id, "", "Tenant id from azure", 0) \
    DECLARE(String, onelake_client_id, "", "Client id from azure", 0) \
    DECLARE(SecretString, onelake_client_secret, "", "Client secret from azure", 0) \
    DECLARE(SecretString, onelake_bearer_token, "", "Pre-obtained bearer token for OneLake, scoped to https://storage.azure.com. The token is static and not refreshed, so a long-lived database must be recreated once it expires", 0) \
    DECLARE(SecretString, onelake_refresh_token, "", "Entra ID refresh token for OneLake. Access tokens are obtained and renewed with it transparently. Requires `onelake_client_id`; `onelake_client_secret` is needed only for confidential app registrations. The refresh token itself is not rotated: once it expires (90 days by default) or is revoked, provide a fresh one with `ALTER DATABASE ... MODIFY SETTING onelake_refresh_token = '<token>'`", 0) \
    DECLARE(Bool, onelake_use_blob_endpoint, true, "Use the Blob endpoint (.blob.fabric.microsoft.com) for OneLake reads; writes use the DFS endpoint (.dfs.fabric.microsoft.com). When disabled, reads use the DFS endpoint too. With remote_url_allow_hosts set, allowlist both hosts or INSERT is rejected", 0) \
    DECLARE(String, google_project_id, "", "Google Cloud project ID for BigLake. Required for BigLake catalog. Used in x-goog-user-project header. If not set and google_adc_quota_project_id is provided, it latter will be used", 0) \
    DECLARE(String, google_service_account, "default", "Google Cloud service account email for metadata service authentication. Default: 'default'. Only used when ADC credentials are not provided", 0) \
    DECLARE(String, google_metadata_service, "metadata.google.internal", "Google Cloud metadata service endpoint for token retrieval. Default: 'metadata.google.internal'. Only used when ADC credentials are not provided", 0) \
    DECLARE(String, google_adc_client_id, "", "Google Application Default Credentials client_id for BigLake. Required if using ADC authentication instead of metadata service", 0) \
    DECLARE(SecretString, google_adc_client_secret, "", "Google Application Default Credentials client_secret for BigLake. Required if using ADC authentication instead of metadata service", 0) \
    DECLARE(SecretString, google_adc_refresh_token, "", "Google Application Default Credentials refresh_token for BigLake. Required if using ADC authentication instead of metadata service", 0) \
    DECLARE(String, google_adc_quota_project_id, "", "Google Application Default Credentials quota_project_id for BigLake. Optional, used if google_project_id is not set", 0) \
    DECLARE(String, google_adc_credentials_file, "", "Deprecated setting, will throw an exception if used", 0) \
    DECLARE(SecretString, google_service_account_key, "", "Content of a Google Cloud service account JSON key file for BigLake. ClickHouse signs a JWT with the key and exchanges it for an access token, which it renews automatically. Used for both the catalog and the data files in Cloud Storage. An alternative to the ADC credentials (google_adc_client_id, google_adc_client_secret, google_adc_refresh_token) that works outside Google Cloud without a user refresh token", 0) \
    DECLARE(String, dlf_access_key_id, "", "Access id of DLF token for Paimon REST Catalog", 0) \
    DECLARE(SecretString, dlf_access_key_secret, "", "Access secret of DLF token for Paimon REST Catalog", 0) \
    DECLARE(Bool, force_add_bucket, false, "When constructing object-storage URLs from the catalog-provided table location and storage_endpoint, prepend the bucket/container name even if the endpoint already contains it. Useful for catalogs that hand back paths without the bucket and expect it to be added at URL construction (Polaris-style paths).", 0) \
    DECLARE(Bool, flat_namespaces, false, "The catalog supports only single-level namespaces, so only top-level namespaces are listed and sub-namespaces are not requested. Set this for Iceberg REST catalogs that reject the `parent` query parameter of the list-namespaces endpoint, such as Apache Polaris federated to AWS Glue, which answers `Glue dataCatalog does not support multipart namespace` with HTTP 400. Some catalogs instead ignore `parent` and echo top-level namespaces back for every parent; without this setting listing them fails. Not needed for catalog types that are always flat (`delta_sharing`, BigLake, S3 Tables).", 0) \
    DECLARE(DatabaseDataLakeSnapshotLoadingMode, snapshot_loading_mode, DatabaseDataLakeSnapshotLoadingMode::AUTO, "Value of the `snapshots` query parameter of the Iceberg REST load-table request: `all` loads every snapshot of the table, `refs` loads only the snapshots referenced by branches and tags. `auto` (the default) uses the `snapshot-loading-mode` that the catalog advertises in its configuration, or `all` if it advertises none. A `snapshot-loading-mode` in the catalog's `overrides` is used even when the setting is set. ClickHouse reads snapshots from the table's metadata file, so `refs` only makes the catalog response smaller, which matters for tables with a long snapshot history. Requires catalog support: some catalogs reject `refs` for tables with statistics files, or omit `metadata-location` from the response.", 0) \

#define LIST_OF_DATABASE_ICEBERG_SETTINGS(M, ALIAS) \
    DATABASE_ICEBERG_RELATED_SETTINGS(M, ALIAS) \
    LIST_OF_DATA_LAKE_STORAGE_SETTINGS(M, ALIAS) \

DECLARE_SETTINGS_TRAITS(DatabaseDataLakeSettingsTraits, LIST_OF_DATABASE_ICEBERG_SETTINGS, LIST_OF_DATABASE_ICEBERG_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(DatabaseDataLakeSettingsTraits, LIST_OF_DATABASE_ICEBERG_SETTINGS, DatabaseDataLakeSettings, DatabaseDataLakeSetting)

DatabaseDataLakeSettings::DatabaseDataLakeSettings() : impl(std::make_unique<DatabaseDataLakeSettingsImpl>())
{
}

DatabaseDataLakeSettings::DatabaseDataLakeSettings(const DatabaseDataLakeSettings & settings)
    : impl(std::make_unique<DatabaseDataLakeSettingsImpl>(*settings.impl))
{
}

DatabaseDataLakeSettings::DatabaseDataLakeSettings(DatabaseDataLakeSettings && settings) noexcept = default;

DatabaseDataLakeSettings::~DatabaseDataLakeSettings() = default;

DATABASE_ICEBERG_SETTINGS_SUPPORTED_TYPES(DatabaseDataLakeSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


void DatabaseDataLakeSettings::applyChanges(const SettingsChanges & changes)
{
    impl->applyChanges(changes);
}

void DatabaseDataLakeSettings::loadFromQuery(const ASTStorage & storage_def, bool is_existing_definition)
{
    if (storage_def.settings)
    {
        try
        {
            for (const auto & change : storage_def.settings->changes)
            {
                /// Only for a new definition, so that an existing one still loads.
                if (!is_existing_definition)
                    checkCanBeSetForDatabase(change.name);
                if (change.name == "disk")
                    DiskFromAST::ensureDiskIsNotInline(change.value);
            }
            impl->applyChanges(storage_def.settings->changes);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for database engine " + storage_def.engine->name);
            throw;
        }
    }
}

SettingsChanges DatabaseDataLakeSettings::allChanged() const
{
    SettingsChanges changes;
    for (const auto & setting : impl->allChanged())
        changes.emplace_back(setting.getName(), setting.getValue());
    return changes;
}

bool DatabaseDataLakeSettings::hasBuiltin(std::string_view name)
{
    return DatabaseDataLakeSettingsImpl::hasBuiltin(name);
}

bool DatabaseDataLakeSettings::isDatabaseAndTableSetting(std::string_view name)
{
    const auto & accessor = DatabaseDataLakeSettingsTraits::Accessor::instance();
    const size_t index = accessor.find(DatabaseDataLakeSettingsTraits::resolveName(name));
    return index != static_cast<size_t>(-1) && accessor.isDatabaseAndTableSetting(index);
}

/// The settings of the data lake table engines that the database checks. The format settings, which it gives to all its
/// tables too, and the obsolete settings, which do nothing, are not here.
#define TABLE_ENGINE_SETTING_NAME(TYPE, NAME, ...) #NAME,
static constexpr auto table_engine_settings
    = std::to_array<std::string_view>({DATA_LAKE_STORAGE_RELATED_SETTINGS(TABLE_ENGINE_SETTING_NAME, TABLE_ENGINE_SETTING_NAME)});
#undef TABLE_ENGINE_SETTING_NAME

void DatabaseDataLakeSettings::checkCanBeSetForDatabase(std::string_view name)
{
    /// An unknown name is reported by `applyChanges`.
    const std::string_view resolved_name = DatabaseDataLakeSettingsTraits::resolveName(name);
    if (!std::ranges::contains(table_engine_settings, resolved_name)
        || DataLake::isOldStaticCredentialsSetting(resolved_name) || isDatabaseAndTableSetting(name))
        return;

    const auto & accessor = DatabaseDataLakeSettingsTraits::Accessor::instance();
    Strings table_settings;
    for (size_t i = 0; i < accessor.size(); ++i)
    {
        if (accessor.isDatabaseAndTableSetting(i))
            table_settings.push_back(accessor.getName(i));
    }
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Table setting `{}` cannot be set for a `DataLakeCatalog` database. "
        "The table settings that the database applies to all its tables are: {}",
        name,
        fmt::join(table_settings, ", "));
}

SettingsChanges DatabaseDataLakeSettings::getTableSettingsChanges() const
{
    auto changes = allChanged();
    std::erase_if(
        changes,
        [](const SettingChange & change)
        {
            return DataLake::isOldStaticCredentialsSetting(change.name)
                || DataLakeStorageSettings::isDeprecatedCatalogSetting(change.name);
        });
    return changes;
}

static const String & getSettingNameByOffset(size_t offset)
{
    const auto & accessor = DatabaseDataLakeSettingsTraits::Accessor::instance();
    const size_t index = accessor.findByOffset(offset);
    if (index == static_cast<size_t>(-1))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown database DataLake setting");
    return accessor.getName(index);
}

const String & DatabaseDataLakeSettings::getSettingName(DatabaseDataLakeSettingsString setting)
{
    return getSettingNameByOffset(setting.offset);
}

const String & DatabaseDataLakeSettings::getSettingName(DatabaseDataLakeSettingsSecretString setting)
{
    return getSettingNameByOffset(setting.offset);
}

const String & DatabaseDataLakeSettings::getSettingName(DatabaseDataLakeSettingsBool setting)
{
    return getSettingNameByOffset(setting.offset);
}

}
