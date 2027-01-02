#include "config.h"

#include <algorithm>
#include <array>
#include <memory>
#include <Databases/DataLake/DatabaseDataLake.h>
#include <Access/ContextAccess.h>
#include <Access/Common/AccessFlags.h>
#include <Core/SettingsEnums.h>
#include <Core/UUID.h>
#include <Databases/DataLake/HiveCatalog.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/Common.h>
#include <Databases/DataLake/ICatalog.h>
#include <Databases/DataLake/StaticStorageCredentials.h>
#include <Databases/DataLake/StorageCredentialsArguments.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <base/scope_guard.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskFromAST.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Object.h>


#if USE_AVRO && USE_PARQUET

#include <Core/Settings.h>

#include <Databases/DatabaseFactory.h>
#include <Databases/DataLake/UnityCatalog.h>
#include <Databases/DataLake/RestCatalog.h>
#include <Databases/DataLake/ClickHouseCatalog.h>
#include <Databases/DataLake/UnityV2Catalog.h>
#include <Databases/DataLake/GlueCatalog.h>
#include <Databases/DataLake/PaimonRestCatalog.h>
#if USE_AWS_S3
#include <Databases/DataLake/S3TablesCatalog.h>
#endif
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>

#include <Storages/ObjectStorage/S3/Configuration.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageNull.h>
#include <TableFunctions/ITableFunction.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergViewMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/StorageView.h>
#include <fmt/ranges.h>
#include <Storages/ObjectStorage/StorageObjectStorageCluster.h>
#include <Storages/ObjectStorage/StorageObjectStorageDefinitions.h>

#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Core/ServerSettings.h>
#include <Common/logger_useful.h>

#include <Formats/FormatFactory.h>

#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/FailPoint.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/ProfileEvents.h>

#if USE_AWS_S3 && USE_GOOGLE_CLOUD
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/gcsSettings.h>
#endif

namespace ProfileEvents
{
    extern const Event DatabaseTablesEnumerated;
}

namespace DB
{
namespace DatabaseDataLakeSetting
{
    extern const DatabaseDataLakeSettingsDatabaseDataLakeCatalogType catalog_type;
    extern const DatabaseDataLakeSettingsString warehouse;
    extern const DatabaseDataLakeSettingsTimezone iceberg_timezone_for_timestamptz;
    extern const DatabaseDataLakeSettingsSecretString catalog_credential;
    extern const DatabaseDataLakeSettingsBool use_unity_catalog_v2;
    extern const DatabaseDataLakeSettingsSecretString auth_header;
    extern const DatabaseDataLakeSettingsString auth_scope;
    extern const DatabaseDataLakeSettingsString storage_endpoint;
    extern const DatabaseDataLakeSettingsS3UriStyle storage_uri_style;
    extern const DatabaseDataLakeSettingsString oauth_server_uri;
    extern const DatabaseDataLakeSettingsBool oauth_server_use_request_body;
    extern const DatabaseDataLakeSettingsBool vended_credentials;
    extern const DatabaseDataLakeSettingsString aws_access_key_id;
    extern const DatabaseDataLakeSettingsSecretString aws_secret_access_key;
    extern const DatabaseDataLakeSettingsString region;
    extern const DatabaseDataLakeSettingsString aws_role_arn;
    extern const DatabaseDataLakeSettingsString aws_role_session_name;
    extern const DatabaseDataLakeSettingsString aws_external_id;
    extern const DatabaseDataLakeSettingsString onelake_tenant_id;
    extern const DatabaseDataLakeSettingsString onelake_client_id;
    extern const DatabaseDataLakeSettingsSecretString onelake_client_secret;
    extern const DatabaseDataLakeSettingsSecretString onelake_bearer_token;
    extern const DatabaseDataLakeSettingsSecretString onelake_refresh_token;
    extern const DatabaseDataLakeSettingsBool onelake_use_blob_endpoint;
    extern const DatabaseDataLakeSettingsString dlf_access_key_id;
    extern const DatabaseDataLakeSettingsSecretString dlf_access_key_secret;
    extern const DatabaseDataLakeSettingsString google_project_id;
    extern const DatabaseDataLakeSettingsString google_service_account;
    extern const DatabaseDataLakeSettingsString google_metadata_service;
    extern const DatabaseDataLakeSettingsString google_adc_client_id;
    extern const DatabaseDataLakeSettingsSecretString google_adc_client_secret;
    extern const DatabaseDataLakeSettingsSecretString google_adc_refresh_token;
    extern const DatabaseDataLakeSettingsString google_adc_quota_project_id;
    extern const DatabaseDataLakeSettingsString google_adc_credentials_file;
    extern const DatabaseDataLakeSettingsSecretString google_service_account_key;
    extern const DatabaseDataLakeSettingsString disk;
    extern const DatabaseDataLakeSettingsBool force_add_bucket;
    extern const DatabaseDataLakeSettingsBool flat_namespaces;
    extern const DatabaseDataLakeSettingsDatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode;
}

namespace Setting
{
    extern const SettingsBool allow_database_iceberg;
    extern const SettingsBool allow_database_unity_catalog;
    extern const SettingsBool allow_database_glue_catalog;
    extern const SettingsBool enable_database_hms_catalog;
    extern const SettingsBool enable_database_paimon_rest_catalog;
    extern const SettingsBool use_hive_partitioning;
    extern const SettingsBool iceberg_list_only_v_prefixed_metadata_files;
    extern const SettingsBool log_queries;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsBool database_datalake_require_metadata_access;
    extern const SettingsBool s3_allow_server_credentials_in_user_queries;
    extern const SettingsBool show_data_lake_catalogs_in_system_tables;
    extern const SettingsUInt64 max_iceberg_view_depth;
}

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
    extern const DataLakeStorageSettingsBool allow_iceberg_compaction;
    extern const DataLakeStorageSettingsString disk;
    extern const DataLakeStorageSettingsNonZeroUInt64 iceberg_format_version;
}

namespace ServerSetting
{
    extern const ServerSettingsBool enable_iceberg_rest_catalog;
    extern const ServerSettingsBool s3_load_table_anonymously_if_credentials_restricted;
}

#if USE_AWS_S3
namespace S3RequestSetting
{
    extern const S3RequestSettingsBool use_idempotency_id;
}
#endif

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int ACCESS_DENIED;
    extern const int INFINITE_LOOP;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_DEEP_RECURSION;
}

namespace FailPoints
{
    extern const char lightweight_show_tables[];
    extern const char datalake_try_get_table_return_nullptr[];
    extern const char datalake_try_get_table_throw[];
    extern const char datalake_get_tables_throw[];
}

namespace
{

/// The tables of other storages take other positional arguments. A table of unknown storage is not read, so it may be
/// shown with the S3 ones.
bool isNonS3StorageType(DatabaseDataLakeStorageType storage_type)
{
    return storage_type == DatabaseDataLakeStorageType::Azure || storage_type == DatabaseDataLakeStorageType::Local
        || storage_type == DatabaseDataLakeStorageType::HDFS;
}

/// The checks of the catalog definition that need no connection, so they also run where building the catalog is deferred.
void throwIfCatalogDefinitionInvalid(const DatabaseDataLakeSettings & settings)
{
    switch (settings[DatabaseDataLakeSetting::catalog_type].value)
    {
        case DatabaseDataLakeCatalogType::NONE:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unspecified catalog type");
        case DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE:
            if (settings[DatabaseDataLakeSetting::google_adc_credentials_file].changed)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "reading google credentials from file is deprecated");
            return;
        case DatabaseDataLakeCatalogType::PAIMON_REST:
            if (!settings[DatabaseDataLakeSetting::catalog_credential].value.empty())
                return;
            if (!settings[DatabaseDataLakeSetting::dlf_access_key_id].value.empty()
                && !settings[DatabaseDataLakeSetting::dlf_access_key_secret].value.empty()
                && !settings[DatabaseDataLakeSetting::region].value.empty())
                return;
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Paimon catalog requires either catalog_credential or (dlf_access_key_id, dlf_access_key_secret and region)");
        default:
            return;
    }
}

DataTypePtr setTimezoneForTimestamptz(const DataTypePtr & type, const String & timezone)
{
    if (const auto * datetime = typeid_cast<const DataTypeDateTime64 *>(type.get()))
    {
        if (datetime->hasExplicitTimeZone() && datetime->getTimeZone().getTimeZone() == "UTC")
            return make_intrusive<DataTypeDateTime64>(datetime->getScale(), timezone);
        return type;
    }
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return makeNullable(setTimezoneForTimestamptz(nullable->getNestedType(), timezone));
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return make_intrusive<DataTypeArray>(setTimezoneForTimestamptz(array->getNestedType(), timezone));
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return make_intrusive<DataTypeMap>(
            setTimezoneForTimestamptz(map->getKeyType(), timezone), setTimezoneForTimestamptz(map->getValueType(), timezone));
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        DataTypes elements;
        for (const auto & element : tuple->getElements())
            elements.push_back(setTimezoneForTimestamptz(element, timezone));
        if (tuple->hasExplicitNames())
            return make_intrusive<DataTypeTuple>(elements, tuple->getElementNames());
        return make_intrusive<DataTypeTuple>(elements);
    }
    return type;
}

NamesAndTypesList getTableSchema(
    const DataLake::ICatalog & catalog, const DataLake::TableMetadata & table_metadata, const DatabaseDataLakeSettings & settings)
{
    const String & timezone = settings[DatabaseDataLakeSetting::iceberg_timezone_for_timestamptz];
    auto schema = table_metadata.getSchema();
    if (catalog.getTableEngineName(table_metadata) != "Iceberg" || timezone == "UTC")
        return schema;
    NamesAndTypesList result;
    for (const auto & column : schema)
        result.emplace_back(column.name, setTimezoneForTimestamptz(column.type, timezone));
    return result;
}

/// In refresh-token mode a single token, minted with `auth_scope`, serves both the OneLake
/// catalog and Azure storage requests, so the scope must be the Azure storage audience.
constexpr auto ONELAKE_STORAGE_AUTH_SCOPE = "https://storage.azure.com/.default";

/// Translate the database-layer `TablesFilter` into the catalog-layer
/// `TableNameFilter` so the catalog can restrict which namespaces it lists.
DataLake::TableNameFilter toCatalogTableNameFilter(const TablesFilter & tables_filter)
{
    DataLake::TableNameFilter filter;
    switch (tables_filter.kind)
    {
        case TablesFilter::Kind::None:
            break;
        case TablesFilter::Kind::In:
            filter.kind = DataLake::TableNameFilter::Kind::In;
            filter.values.assign(tables_filter.names->begin(), tables_filter.names->end());
            break;
        case TablesFilter::Kind::Like:
            filter.kind = DataLake::TableNameFilter::Kind::Like;
            filter.value = tables_filter.pattern;
            break;
    }
    return filter;
}

#if USE_AWS_S3 && USE_GOOGLE_CLOUD
/// The catalog reports the absolute location of a table (`gs://bucket/path/to/table`), while a
/// configuration built from a `disk` takes a path relative to the disk's root, and the native GCS
/// disk reads every key from its own bucket. Convert the location to that relative path, and reject
/// a location outside of the disk's bucket and key prefix instead of reading another object.
String getGCSDiskRelativeTableLocation(const String & table_location, const String & disk_name)
{
    const auto disk_settings = Context::getGlobalContextInstance()->getDisk(disk_name)->getObjectStorage()->getGCSObjectStorageSettings();

    String bucket;
    String key_prefix;
    String endpoint_override;
    parseGCSEndpoint(table_location, bucket, key_prefix, endpoint_override);

    /// Both key prefixes are normalized: empty or ending with `/`, so the comparison is component-aligned.
    if (bucket != disk_settings->bucket || !key_prefix.starts_with(disk_settings->key_prefix)
        || key_prefix.size() == disk_settings->key_prefix.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table location '{}' reported by the catalog is not inside the root of disk '{}' (bucket '{}', key prefix '{}'), "
            "so it cannot be read through that disk",
            table_location, disk_name, disk_settings->bucket, disk_settings->key_prefix);

    String relative_path = key_prefix.substr(disk_settings->key_prefix.size());
    relative_path.pop_back();
    return relative_path;
}
#endif

/// Readable listed tables kept by `keep_table_name`, each once: a catalog can list a table more than once.
VectorWithMemoryTracking<String> getVisibleTableNames(const DataLake::CatalogTables & catalog_tables, const IDatabase::FilterByNameFunction & keep_table_name)
{
    VectorWithMemoryTracking<String> names;
    UnorderedSetWithMemoryTracking<std::string_view> seen;
    for (const auto & catalog_table : catalog_tables)
    {
        if (!catalog_table.is_readable)
            continue;
        if (keep_table_name && !keep_table_name(catalog_table.name))
            continue;
        if (seen.insert(catalog_table.name).second)
            names.push_back(catalog_table.name);
    }
    return names;
}

}

DatabaseDataLake::DatabaseDataLake(
    const std::string & database_name_,
    const std::string & url_,
    const DatabaseDataLakeSettings & settings_,
    ASTPtr database_engine_definition_,
    ASTPtr table_engine_definition_,
    UUID uuid,
    bool allow_server_credentials_in_user_queries_,
    bool is_loading_from_existing_metadata_,
    LoadingStrictnessLevel table_definition_mode_,
    bool is_fresh_definition,
    bool defer_catalog_initialization)
    : IDatabase(database_name_)
    , url(url_)
    , database_settings(std::make_unique<const DatabaseDataLakeSettings>(settings_))
    , database_engine_definition(database_engine_definition_->formatWithSecretsOneLine<SecretString>())
    , table_engine_definition(table_engine_definition_->formatWithSecretsOneLine<SecretString>())
    , log(getLogger("DatabaseDataLake(" + database_name_ + ")"))
    , allow_server_credentials_in_user_queries(allow_server_credentials_in_user_queries_)
    , is_loading_from_existing_metadata(is_loading_from_existing_metadata_)
    , table_definition_mode(table_definition_mode_)
    , db_uuid(uuid)
{
    validateSettings(is_fresh_definition);
    /// On ATTACH (server startup / user `ATTACH DATABASE`) or `RESTORE DATABASE` defer catalog construction to
    ///  first use: building it can perform network I/O or credential validation that must not block startup.
    ///  On CREATE build eagerly so misconfiguration (including a restricted server-credential catalog) is
    ///  reported immediately.
    if (!defer_catalog_initialization)
    {
        /// Nothing can use the database before it is constructed, so if the catalog is unavailable,
        /// the reason is not needed: `getCatalog` tries to build the catalog again anyway.
        const auto settings = database_settings.get();
        String unavailable_reason;
        if (auto catalog = createCatalogOrLeaveUnavailable(*settings, unavailable_reason))
            catalog_impl.set(std::make_unique<CatalogWithSettings>(CatalogWithSettings{settings, std::move(catalog)}));
    }
}

void DatabaseDataLake::validateSettings(bool is_fresh_definition)
{
    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    if (settings[DatabaseDataLakeSetting::catalog_type].value == DB::DatabaseDataLakeCatalogType::GLUE)
    {
        if (settings[DatabaseDataLakeSetting::region].value.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "`region` setting cannot be empty for Glue catalog. "
                "Please specify 'SETTINGS region=<region_name>' in the CREATE DATABASE query");
    }
    else if (settings[DatabaseDataLakeSetting::catalog_type].value == DB::DatabaseDataLakeCatalogType::S3_TABLES)
    {
        if (settings[DatabaseDataLakeSetting::region].value.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "`region` setting cannot be empty for S3 Tables catalog. "
                "Please specify 'SETTINGS region=<region_name>' in the CREATE DATABASE query");

        if (settings[DatabaseDataLakeSetting::warehouse].value.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "`warehouse` setting cannot be empty for S3 Tables catalog. "
                "Please specify 'SETTINGS warehouse=<table_bucket_arn>' in the CREATE DATABASE query");
    }
    else if (settings[DatabaseDataLakeSetting::warehouse].value.empty())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "`warehouse` setting cannot be empty. "
            "Please specify 'SETTINGS warehouse=<warehouse_name>' in the CREATE DATABASE query");
    }

    if (settings[DatabaseDataLakeSetting::catalog_type].value == DB::DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE
        && settings[DatabaseDataLakeSetting::disk].changed)
    {
        /// The Google credentials of a BigLake catalog are also the credentials of its tables' data files, and they
        /// reach the tables through `StorageS3Configuration::fromAST` only (see `applyCatalogSpecificConfiguration`).
        /// A table built on a disk takes the disk's own credentials instead (`fromDisk`), so the user-supplied
        /// credentials would silently apply to the catalog but not to the data. Refuse the combination.
        const bool has_google_credentials = !settings[DatabaseDataLakeSetting::google_service_account_key].value.empty()
            || !settings[DatabaseDataLakeSetting::google_adc_client_id].value.empty()
            || !settings[DatabaseDataLakeSetting::google_adc_client_secret].value.empty()
            || !settings[DatabaseDataLakeSetting::google_adc_refresh_token].value.empty();
        /// Only fresh definitions are refused: a stored one (replayed at server startup or re-attached with a short
        /// `ATTACH DATABASE` after `DETACH`) must still load, so it keeps the previous behavior (the data files are
        /// read with the credentials of the disk).
        if (has_google_credentials && !is_fresh_definition)
            LOG_WARNING(log, "The `disk` setting of a BigLake catalog is combined with Google credentials: the data files "
                "are read with the credentials of the disk, not with the credentials of the catalog");
        else if (has_google_credentials)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The `disk` setting cannot be combined with `google_service_account_key` or the Google ADC credentials "
                "(google_adc_client_id, google_adc_client_secret, google_adc_refresh_token) of a BigLake catalog: "
                "the data files of a table on a disk are read with the credentials of the disk, not with the "
                "credentials of the catalog");
    }

    /// A stored definition reports these when the catalog is first used.
    if (is_fresh_definition)
        throwIfCatalogDefinitionInvalid(settings);
}

std::shared_ptr<DataLake::ICatalog> DatabaseDataLake::createCatalog(const DatabaseDataLakeSettings & settings) const
{
    /// This runs either from the constructor (CREATE, eager) or from `getCatalog` on first access (ATTACH, lazy),
    /// possibly from several threads at once.
    throwIfCatalogDefinitionInvalid(settings);

    auto catalog_parameters = DataLake::CatalogSettings{
        .storage_endpoint = settings[DatabaseDataLakeSetting::storage_endpoint].value,
        .aws_access_key_id = settings[DatabaseDataLakeSetting::aws_access_key_id].value,
        .aws_secret_access_key = settings[DatabaseDataLakeSetting::aws_secret_access_key].value,
        .region = settings[DatabaseDataLakeSetting::region].value,
        .aws_role_arn = settings[DatabaseDataLakeSetting::aws_role_arn].value,
        .aws_role_session_name = settings[DatabaseDataLakeSetting::aws_role_session_name].value,
        .aws_external_id = settings[DatabaseDataLakeSetting::aws_external_id].value,
    };

    const auto snapshot_loading_mode = settings[DatabaseDataLakeSetting::snapshot_loading_mode].value;

    std::shared_ptr<DataLake::ICatalog> catalog;
    switch (settings[DatabaseDataLakeSetting::catalog_type].value)
    {
        case DB::DatabaseDataLakeCatalogType::ICEBERG_REST:
        {
            catalog = std::make_shared<DataLake::RestCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                settings[DatabaseDataLakeSetting::catalog_credential].value,
                settings[DatabaseDataLakeSetting::auth_scope].value,
                settings[DatabaseDataLakeSetting::auth_header].value,
                settings[DatabaseDataLakeSetting::oauth_server_uri].value,
                settings[DatabaseDataLakeSetting::oauth_server_use_request_body].value,
                settings[DatabaseDataLakeSetting::flat_namespaces].value,
                Context::getGlobalContextInstance(),
                snapshot_loading_mode);
            break;
        }
        case DB::DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE:
        {
            catalog = std::make_shared<DataLake::ClickHouseCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                settings[DatabaseDataLakeSetting::flat_namespaces].value,
                Context::getGlobalContextInstance(),
                snapshot_loading_mode);
            break;
        }
        case DB::DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING:
        {
            /// Databricks Delta Sharing speaks plain Iceberg REST; it differs only in having flat
            /// (single-level) namespaces, which `DeltaSharingCatalog` reports via its catalog type.
            catalog = std::make_shared<DataLake::DeltaSharingCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                settings[DatabaseDataLakeSetting::catalog_credential].value,
                settings[DatabaseDataLakeSetting::auth_scope].value,
                settings[DatabaseDataLakeSetting::auth_header].value,
                settings[DatabaseDataLakeSetting::oauth_server_uri].value,
                settings[DatabaseDataLakeSetting::oauth_server_use_request_body].value,
                settings[DatabaseDataLakeSetting::flat_namespaces].value,
                Context::getGlobalContextInstance(),
                snapshot_loading_mode);
            break;
        }
        case DB::DatabaseDataLakeCatalogType::ICEBERG_HORIZON:
        {
            /// Snowflake Horizon embeds Polaris and speaks Iceberg REST, but authenticates with
            /// PAT/JWT as OAuth client_secret (optionally without client_id) and scope
            /// `session:role:<ROLE>`. `HorizonCatalog` accepts bare secrets as credentials.
            catalog = std::make_shared<DataLake::HorizonCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                settings[DatabaseDataLakeSetting::catalog_credential].value,
                settings[DatabaseDataLakeSetting::auth_scope].value,
                settings[DatabaseDataLakeSetting::auth_header].value,
                settings[DatabaseDataLakeSetting::oauth_server_uri].value,
                settings[DatabaseDataLakeSetting::oauth_server_use_request_body].value,
                settings[DatabaseDataLakeSetting::flat_namespaces].value,
                Context::getGlobalContextInstance(),
                snapshot_loading_mode);
            break;
        }
        case DB::DatabaseDataLakeCatalogType::ICEBERG_ONELAKE:
        {
            /// The default `auth_scope` value targets Iceberg REST catalogs; for OneLake the
            /// token audience is Azure storage unless the user overrides it explicitly.
            const std::string onelake_auth_scope = settings[DatabaseDataLakeSetting::auth_scope].changed
                ? settings[DatabaseDataLakeSetting::auth_scope].value
                : ONELAKE_STORAGE_AUTH_SCOPE;
            catalog = std::make_shared<DataLake::OneLakeCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                settings[DatabaseDataLakeSetting::onelake_tenant_id].value,
                settings[DatabaseDataLakeSetting::onelake_client_id].value,
                settings[DatabaseDataLakeSetting::onelake_client_secret].value,
                settings[DatabaseDataLakeSetting::onelake_bearer_token].value,
                settings[DatabaseDataLakeSetting::onelake_refresh_token].value,
                onelake_auth_scope,
                settings[DatabaseDataLakeSetting::oauth_server_uri].value,
                settings[DatabaseDataLakeSetting::oauth_server_use_request_body].value,
                settings[DatabaseDataLakeSetting::flat_namespaces].value,
                Context::getGlobalContextInstance(),
                snapshot_loading_mode);
            break;
        }
        case DB::DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE:
        {
            std::string google_project_id = settings[DatabaseDataLakeSetting::google_project_id].value;
            std::string google_service_account = settings[DatabaseDataLakeSetting::google_service_account].value;
            std::string google_metadata_service = settings[DatabaseDataLakeSetting::google_metadata_service].value;
            std::string google_adc_client_id = settings[DatabaseDataLakeSetting::google_adc_client_id].value;
            std::string_view google_adc_client_secret = settings[DatabaseDataLakeSetting::google_adc_client_secret].value;
            std::string_view google_adc_refresh_token = settings[DatabaseDataLakeSetting::google_adc_refresh_token].value;
            std::string google_adc_quota_project_id = settings[DatabaseDataLakeSetting::google_adc_quota_project_id].value;
            std::string_view google_service_account_key = settings[DatabaseDataLakeSetting::google_service_account_key].value;

            catalog = std::make_shared<DataLake::BigLakeCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                google_project_id,
                google_service_account,
                google_metadata_service,
                google_adc_client_id,
                google_adc_client_secret,
                google_adc_refresh_token,
                google_adc_quota_project_id,
                google_service_account_key,
                Context::getGlobalContextInstance(),
                allow_server_credentials_in_user_queries,
                snapshot_loading_mode);
            break;
        }
        case DB::DatabaseDataLakeCatalogType::UNITY:
        {
            if (!settings[DatabaseDataLakeSetting::use_unity_catalog_v2])
            {
                catalog = std::make_shared<DataLake::UnityCatalog>(
                    settings[DatabaseDataLakeSetting::warehouse].value,
                    url,
                    settings[DatabaseDataLakeSetting::catalog_credential].value,
                    Context::getGlobalContextInstance());
                break;
            }

            /// Databricks OIDC expects `all-apis`; the default `auth_scope` value targets Iceberg REST catalogs.
            const std::string unity_auth_scope = settings[DatabaseDataLakeSetting::auth_scope].changed
                ? settings[DatabaseDataLakeSetting::auth_scope].value
                : "all-apis";
            catalog = std::make_shared<DataLake::UnityV2Catalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                settings[DatabaseDataLakeSetting::catalog_credential].value,
                unity_auth_scope,
                settings[DatabaseDataLakeSetting::auth_header].value,
                settings[DatabaseDataLakeSetting::oauth_server_uri].value,
                Context::getGlobalContextInstance(),
                snapshot_loading_mode);
            break;
        }

        case DB::DatabaseDataLakeCatalogType::GLUE:
        {
#if USE_AWS_S3 && USE_AVRO
            catalog = std::make_shared<DataLake::GlueCatalog>(
                url,
                Context::getGlobalContextInstance(),
                catalog_parameters,
                table_engine_definition,
                table_definition_mode,
                allow_server_credentials_in_user_queries);
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot use Glue catalog: ClickHouse was compiled without AWS S3 or Avro support");
#endif
        }
        case DB::DatabaseDataLakeCatalogType::ICEBERG_HIVE:
        {
#if USE_HIVE
            catalog = std::make_shared<DataLake::HiveCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                Context::getGlobalContextInstance());
            break;
#else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use 'hive' database engine: ClickHouse was compiled without USE_HIVE built option");
#endif
        }
        case DB::DatabaseDataLakeCatalogType::NONE:
        {
            catalog = nullptr;
            break;
        }
        case DB::DatabaseDataLakeCatalogType::PAIMON_REST:
        {
            if (!settings[DatabaseDataLakeSetting::catalog_credential].value.empty())
            {
                catalog = std::make_shared<DataLake::PaimonRestCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                DataLake::PaimonToken(settings[DatabaseDataLakeSetting::catalog_credential].value),
                settings[DatabaseDataLakeSetting::region].value,
                Context::getGlobalContextInstance());
            }
            else
            {
                catalog = std::make_shared<DataLake::PaimonRestCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                DataLake::PaimonToken(settings[DatabaseDataLakeSetting::dlf_access_key_id].value, settings[DatabaseDataLakeSetting::dlf_access_key_secret].value),
                settings[DatabaseDataLakeSetting::region].value,
                Context::getGlobalContextInstance());
            }
            break;
        }
        case DB::DatabaseDataLakeCatalogType::S3_TABLES:
        {
#if USE_AWS_S3
            catalog = std::make_shared<DataLake::S3TablesCatalog>(
                settings[DatabaseDataLakeSetting::warehouse].value,
                url,
                settings[DatabaseDataLakeSetting::region].value,
                catalog_parameters,
                Context::getGlobalContextInstance(),
                allow_server_credentials_in_user_queries,
                snapshot_loading_mode);
            break;
#else
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Amazon S3 Tables catalog requires ClickHouse built with USE_AWS_S3");
#endif
        }
    }

    if (auto rest_catalog = std::dynamic_pointer_cast<DataLake::RestCatalog>(catalog))
        rest_catalog->setVendedCredentials(settings[DatabaseDataLakeSetting::vended_credentials].value);
    else if (auto unity_catalog = std::dynamic_pointer_cast<DataLake::UnityV2Catalog>(catalog))
        unity_catalog->setVendedCredentials(settings[DatabaseDataLakeSetting::vended_credentials].value);

    return catalog;
}

std::shared_ptr<DataLake::ICatalog> DatabaseDataLake::getCatalog() const
{
    const auto settings = database_settings.get();
    if (const auto current = catalog_impl.get(); current && !current->isChanged(settings))
        return current->catalog;

    /// Lazily build the catalog on first access for databases attached at startup (see ctor), or after the settings
    /// changed. It can take long: for example, a REST catalog reads its config over the network, with retries. Nothing
    /// is locked meanwhile, so a slow catalog does not block other users of the database, such as `ALTER DATABASE`, and
    /// each query waits only for its own attempt. If several queries build it at the same time, the last one is kept.
    String unavailable_reason;
    if (auto catalog = createCatalogOrLeaveUnavailable(*settings, unavailable_reason))
    {
        catalog_impl.set(std::make_unique<CatalogWithSettings>(CatalogWithSettings{settings, catalog}));
        return catalog;
    }

    throw Exception(
        ErrorCodes::ACCESS_DENIED,
        "DataLakeCatalog database is inaccessible: its catalog uses server-managed credentials that are "
        "restricted for user queries and could not be resolved when the database was loaded from metadata. "
#if CLICKHOUSE_CLOUD
        "Recreate the database with explicit catalog credentials (for a Glue catalog, an IAM role via "
        "aws_role_arn = '...'; for a BigLake catalog, a Google ADC triple). Reason: {}",
#else
        "Provide explicit credentials, or enable `s3_allow_server_credentials_in_user_queries`. Reason: {}",
#endif
        unavailable_reason);
}

std::shared_ptr<DataLake::ICatalog> DatabaseDataLake::createCatalogOrLeaveUnavailable(
    const DatabaseDataLakeSettings & settings, String & unavailable_reason) const
{
    try
    {
        return createCatalog(settings);
    }
    catch (const Exception & e)
    {
        /// On metadata load, a catalog that resolves the now-restricted server identity must not abort startup:
        /// leave it unavailable (`getCatalog` reports the reason on every query), mirroring S3/S3Queue tables.
        if (is_loading_from_existing_metadata && e.code() == ErrorCodes::ACCESS_DENIED
            && Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::s3_load_table_anonymously_if_credentials_restricted])
        {
            LOG_WARNING(
                log,
                "Loading this DataLakeCatalog database without a working catalog client: it resolves "
                "server-managed credentials that are restricted for user queries "
                "(s3_allow_server_credentials_in_user_queries = 0). The database will be inaccessible until "
                "its credentials resolve to a permitted source. Set the server setting "
                "s3_load_table_anonymously_if_credentials_restricted = 0 to fail loading instead. Reason: {}",
                e.message());
            unavailable_reason = e.message();
            return nullptr;
        }
        throw;
    }
}

static DatabaseDataLakeStorageType toDataLakeStorageType(ObjectStorageType type);

std::shared_ptr<StorageObjectStorageConfiguration> DatabaseDataLake::getConfiguration(
    DatabaseDataLakeStorageType type,
    DataLakeStorageSettingsPtr storage_settings,
    DataLake::DataLakeTableFormat table_format) const
{
    /// TODO: add tests for azure, local storage types.

    auto catalog = getCatalog();
    auto catalog_type = catalog->getCatalogType();

    /// `UnityV2Catalog` serves both formats. Its Iceberg tables need the same configuration as an
    /// Iceberg REST catalog, so route them to that arm; the legacy catalog never reports Iceberg.
    if (catalog_type == DatabaseDataLakeCatalogType::UNITY && table_format == DataLake::DataLakeTableFormat::ICEBERG)
        catalog_type = DatabaseDataLakeCatalogType::ICEBERG_REST;

#if USE_AWS_S3 && USE_GOOGLE_CLOUD
    /// Catalogs report a `gs://` location as `S3` storage, but a native GCS disk is not an S3 backend: only the
    /// native GCS configuration can be built from it, and it reads Iceberg tables only, like the `Iceberg` table engine.
    if (type != DatabaseDataLakeStorageType::Other && (*storage_settings)[DataLakeStorageSetting::disk].changed)
    {
        const auto & disk_name = (*storage_settings)[DataLakeStorageSetting::disk].value;
        auto disk = Context::getGlobalContextInstance()->getDisk(disk_name);
        if (disk->getObjectStorage()->getType() == ObjectStorageType::GCS)
        {
            if (type == DatabaseDataLakeStorageType::S3 && table_format == DataLake::DataLakeTableFormat::ICEBERG)
                return std::make_shared<StorageGCSIcebergConfiguration>(storage_settings);
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Disk '{}' is a native Google Cloud Storage disk, which only Iceberg tables in Google Cloud Storage can use, "
                "while the catalog reports table format {} and storage type {}",
                disk_name, table_format, type);
        }
    }
#endif

    /// A configuration chosen by the storage type of the table is built from the disk, so the disk must be of that type.
    if (type != DatabaseDataLakeStorageType::Other && (*storage_settings)[DataLakeStorageSetting::disk].changed)
    {
        const auto & disk_name = (*storage_settings)[DataLakeStorageSetting::disk].value;
        const auto disk_type = Context::getGlobalContextInstance()->getDisk(disk_name)->getObjectStorage()->getType();
        if (toDataLakeStorageType(disk_type) != type)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Disk '{}' is backed by {} object storage, so it cannot read a table that the catalog places in {} storage",
                disk_name, disk_type, type);
    }

    switch (catalog_type)
    {
        case DatabaseDataLakeCatalogType::ICEBERG_ONELAKE:
        {
            switch (type)
            {
#if USE_AZURE_BLOB_STORAGE
                case DB::DatabaseDataLakeStorageType::Azure:
                {
                    return std::make_shared<StorageAzureIcebergConfiguration>(storage_settings);
                }
#endif
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "Server does not contain support for storage type {} for Iceberg OneLake catalog",
                                    type);
            }
        }
        case DatabaseDataLakeCatalogType::ICEBERG_HIVE:
        case DatabaseDataLakeCatalogType::ICEBERG_REST:
        case DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE:
        case DatabaseDataLakeCatalogType::S3_TABLES:
        case DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING:
        case DatabaseDataLakeCatalogType::ICEBERG_HORIZON:
        case DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE:
        {
            switch (type)
            {
#if USE_AWS_S3
                case DB::DatabaseDataLakeStorageType::S3:
                {
                    return std::make_shared<StorageS3IcebergConfiguration>(storage_settings);
                }
#endif
#if USE_AZURE_BLOB_STORAGE
                case DB::DatabaseDataLakeStorageType::Azure:
                {
                    return std::make_shared<StorageAzureIcebergConfiguration>(storage_settings);
                }
#endif
#if USE_HDFS
                case DB::DatabaseDataLakeStorageType::HDFS:
                {
                    return std::make_shared<StorageHDFSIcebergConfiguration>(storage_settings);
                }
#endif
                case DB::DatabaseDataLakeStorageType::Local:
                {
                    return std::make_shared<StorageLocalIcebergConfiguration>(storage_settings);
                }
                /// Fake storage in case when catalog store not only
                /// primary-type tables (DeltaLake or Iceberg), but for
                /// examples something else like INFORMATION_SCHEMA.
                /// Such tables are unreadable, but at least we can show
                /// them in SHOW CREATE TABLE, as well we can show their
                /// schema.
                /// We use local as substitution for fake because it has 0
                /// dependencies and the most lightweight
                case DB::DatabaseDataLakeStorageType::Other:
                {
                    return std::make_shared<StorageLocalIcebergConfiguration>(storage_settings);
                }
#if !USE_AWS_S3 || !USE_AZURE_BLOB_STORAGE || !USE_HDFS
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "Server does not contain support for storage type {} for Iceberg Rest catalog",
                                    type);
#endif
            }
        }
        case DatabaseDataLakeCatalogType::UNITY:
        {
#if USE_DELTA_KERNEL_RS
            switch (type)
            {
#if USE_AWS_S3
                case DB::DatabaseDataLakeStorageType::S3:
                {
                    return std::make_shared<StorageS3DeltaLakeConfiguration>(storage_settings);
                }
#endif
#if USE_AZURE_BLOB_STORAGE
                case DB::DatabaseDataLakeStorageType::Azure:
                {
                    return std::make_shared<StorageAzureDeltaLakeConfiguration>(storage_settings);
                }
#endif
                case DB::DatabaseDataLakeStorageType::Local:
                {
                    return std::make_shared<StorageLocalDeltaLakeConfiguration>(storage_settings);
                }
                /// Fake storage in case when catalog store not only
                /// primary-type tables (DeltaLake or Iceberg), but for
                /// examples something else like INFORMATION_SCHEMA.
                /// Such tables are unreadable, but at least we can show
                /// them in SHOW CREATE TABLE, as well we can show their
                /// schema.
                /// We use local as substitution for fake because it has 0
                /// dependencies and the most lightweight
                case DB::DatabaseDataLakeStorageType::Other:
                {
                    return std::make_shared<StorageLocalDeltaLakeConfiguration>(storage_settings);
                }
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "Server does not contain support for storage type {} for Unity catalog",
                                    type);
            }
#else
            /// The Unity catalogs mark Delta Lake tables unreadable without `delta-kernel-rs`.
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Unity catalog requires the server to be built with delta-kernel-rs");
#endif
        }
        case DatabaseDataLakeCatalogType::GLUE:
        {
            switch (type)
            {
#if USE_AWS_S3
                case DB::DatabaseDataLakeStorageType::S3:
                {
                    return std::make_shared<StorageS3IcebergConfiguration>(storage_settings);
                }
#endif
                case DB::DatabaseDataLakeStorageType::Other:
                {
                    return std::make_shared<StorageLocalIcebergConfiguration>(storage_settings);
                }
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "Server does not contain support for storage type {} for Glue catalog",
                                    type);
            }
        }
        case DatabaseDataLakeCatalogType::PAIMON_REST:
        {
            switch (type)
            {
#if USE_AWS_S3
                case DB::DatabaseDataLakeStorageType::S3:
                {
                    return std::make_shared<StorageS3PaimonConfiguration>(storage_settings);
                }
#endif
#if USE_AZURE_BLOB_STORAGE
                case DB::DatabaseDataLakeStorageType::Azure:
                {
                    return std::make_shared<StorageAzurePaimonConfiguration>(storage_settings);
                }
#endif
#if USE_HDFS
                case DB::DatabaseDataLakeStorageType::HDFS:
                {
                    return std::make_shared<StorageHDFSPaimonConfiguration>(storage_settings);
                }
#endif
                case DB::DatabaseDataLakeStorageType::Local:
                {
                    return std::make_shared<StorageLocalPaimonConfiguration>(storage_settings);
                }
                case DB::DatabaseDataLakeStorageType::Other:
                {
                    return std::make_shared<StorageLocalPaimonConfiguration>(storage_settings);
                }
#if !USE_AWS_S3 || !USE_AZURE_BLOB_STORAGE || !USE_HDFS
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "Server does not contain support for storage type {} for Iceberg Rest catalog",
                                    type);
#endif
            }
        }
        case DatabaseDataLakeCatalogType::NONE:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unspecified catalog type");
    }
}

std::string DatabaseDataLake::getStorageEndpointForTable(
    const DataLake::ICatalog & catalog, const DataLake::TableMetadata & table_metadata) const
{
    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    /// The endpoint that the catalog sets for all its tables is the last resort: the one that came with the table
    /// takes precedence, as in Iceberg Java and PyIceberg, and `storage_endpoint` takes precedence over both.
    auto endpoint = settings[DatabaseDataLakeSetting::storage_endpoint].value;
    if (endpoint.empty() && table_metadata.getEndpoint().empty() && table_metadata.isS3Location())
        endpoint = catalog.getStorageEndpoint();

    auto table_url = endpoint.empty()
        ? table_metadata.getLocation()
        : table_metadata.getLocationWithEndpoint(endpoint, settings[DatabaseDataLakeSetting::storage_uri_style]);
    /// Only the S3 configuration parses this as a URI and decodes the key from it, the others take the path verbatim.
    if (table_metadata.isS3Location())
        return DataLake::encodeLocationForURI(table_url);
    return table_url;
}

bool DatabaseDataLake::catalogManagesProviderChain(const DataLake::ICatalog & catalog)
{
    return catalog.getCatalogType() == DatabaseDataLakeCatalogType::GLUE;
}

bool DatabaseDataLake::catalogConfiguresStorageAccess(const DataLake::ICatalog & catalog)
{
    const auto catalog_type = catalog.getCatalogType();
    return catalog_type == DatabaseDataLakeCatalogType::ICEBERG_ONELAKE
        || catalog_type == DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE
        || catalog_type == DatabaseDataLakeCatalogType::PAIMON_REST;
}

DatabaseDataLake::TableEngineArgs DatabaseDataLake::buildTableEngineArgs(
    const DatabaseDataLakeSettings & settings,
    const DataLake::ICatalog & catalog,
    const DataLake::TableMetadata & table_metadata,
    bool lightweight) const
{
    TableEngineArgs result;

    /// Take database engine definition AST as base.
    auto table_engine_definition_ast = parseDatabaseEngineDefinition(table_engine_definition);
    ASTStorage * storage = table_engine_definition_ast->as<ASTStorage>();
    if (storage->engine->arguments)
        result.args = storage->engine->arguments->children;

    if (table_metadata.hasLocation())
    {
        auto table_endpoint = getStorageEndpointForTable(catalog, table_metadata);
        LOG_DEBUG(log, "Table endpoint {}", table_endpoint);
        if (table_endpoint.starts_with(DataLake::FILE_PATH_PREFIX))
            table_endpoint = table_endpoint.substr(DataLake::FILE_PATH_PREFIX.length());
        if (result.args.empty())
            result.args.emplace_back(make_intrusive<ASTLiteral>(table_endpoint));
        else
            result.args[0] = make_intrusive<ASTLiteral>(table_endpoint);
    }

    auto storage_type_from_catalog = catalog.getStorageType();
    if (storage_type_from_catalog.has_value())
    {
        result.storage_type = storage_type_from_catalog.value();
    }
    else
    {
        if (table_metadata.hasLocation() || !lightweight)
            result.storage_type = table_metadata.getStorageType();
    }
    /// A table on a `disk` reads its positional arguments as the format and the compression method.
    if (!settings[DatabaseDataLakeSetting::disk].changed && !isNonS3StorageType(result.storage_type))
        DataLake::rewriteS3CredentialArguments(result.args);

    /// Only one arg means the user gave no credentials in CREATE DATABASE. Find them elsewhere.
    if (result.args.size() == 1)
    {
        std::optional<StorageCredentials> static_credentials;
        if (!catalogManagesProviderChain(catalog))
            static_credentials = DataLake::tryGetStaticStorageCredentials(result.storage_type, settings);

        if (table_metadata.hasStorageCredentials())
        {
            LOG_DEBUG(log, "Using credentials from the catalog");
            DataLake::addCredentialsToEngineArgs(result.args, *table_metadata.getStorageCredentials());
            result.catalog_credentials_applied = true;
        }
        else if (static_credentials)
        {
            LOG_TRACE(log, "Using static credentials from database settings");
            DataLake::addCredentialsToEngineArgs(result.args, *static_credentials);
        }
        /// HDFS authenticates (e.g. with Kerberos) through the server's `hdfs` configuration, not through engine arguments.
        else if (!lightweight && table_metadata.requiresCredentials() && !catalogConfiguresStorageAccess(catalog)
                 && result.storage_type != DatabaseDataLakeStorageType::HDFS)
        {
            throw Exception(
               ErrorCodes::BAD_ARGUMENTS,
               "Either vended credentials need to be enabled "
               "or storage credentials need to be specified in database engine arguments in CREATE query");
        }
    }

    return result;
}

static DatabaseDataLakeStorageType toDataLakeStorageType(ObjectStorageType type)
{
    switch (type)
    {
        case ObjectStorageType::S3:
            return DatabaseDataLakeStorageType::S3;
        /// Catalogs report a `gs://` location as `S3` storage (see `ICatalog`), and the native GCS
        /// backend reaches the same buckets.
        case ObjectStorageType::GCS:
            return DatabaseDataLakeStorageType::S3;
        case ObjectStorageType::Azure:
            return DatabaseDataLakeStorageType::Azure;
        case ObjectStorageType::HDFS:
            return DatabaseDataLakeStorageType::HDFS;
        case ObjectStorageType::Local:
            return DatabaseDataLakeStorageType::Local;
        case ObjectStorageType::None:
        case ObjectStorageType::Web:
        case ObjectStorageType::SFTP:
        case ObjectStorageType::Max:
            return DatabaseDataLakeStorageType::Other;
    }
}

void DatabaseDataLake::applyCatalogSpecificConfiguration([[maybe_unused]] StorageObjectStorageConfiguration & configuration) const
{
    const auto settings_version = database_settings.get();
    [[maybe_unused]] const DatabaseDataLakeSettings & settings = *settings_version;

    auto catalog = getCatalog();

    if (catalog->getCatalogType() == DatabaseDataLakeCatalogType::ICEBERG_ONELAKE)
    {
#if USE_AZURE_BLOB_STORAGE
        auto * azure_configuration = dynamic_cast<StorageAzureConfiguration *>(&configuration);
        if (!azure_configuration)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Configuration is not azure type for one lake catalog");
        const auto onelake_catalog = std::static_pointer_cast<DataLake::OneLakeCatalog>(catalog);
        const auto auth = onelake_catalog->getStateSnapshot();
        /// In refresh-token mode the storage layer asks the catalog client for a valid
        /// access token on every request; the catalog renews it transparently.
        AzureBlobStorage::TokenProviderCredential::TokenProvider access_token_provider;
        if (!auth->refresh_token.empty())
            access_token_provider = [onelake_catalog] { return onelake_catalog->getCurrentAccessToken(); };
        azure_configuration->setInitializationAsOneLake(
            auth->client_id,
            auth->client_secret,
            auth->tenant_id,
            auth->bearer_token,
            std::move(access_token_provider),
            settings[DatabaseDataLakeSetting::onelake_use_blob_endpoint].value
        );
#else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Server does not contain support for storage type Azure for Iceberg OneLake catalog");
#endif
    }

    if (catalog->getCatalogType() == DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE)
    {
#if USE_AWS_S3
        auto * s3_configuration = dynamic_cast<StorageS3Configuration *>(&configuration);
        if (!s3_configuration)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Configuration is not S3 type for BigLake catalog");
        const auto & biglake_catalog = assert_cast<const DataLake::BigLakeCatalog &>(*catalog);
        s3_configuration->setInitializationAsBigLake(
            biglake_catalog.getGoogleADCClientId(),
            biglake_catalog.getGoogleADCClientSecret(),
            biglake_catalog.getGoogleADCRefreshToken(),
            biglake_catalog.getGoogleServiceAccountKey()
        );
#else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Server does not contain support for storage type S3 for Iceberg BigLake catalog");
#endif
    }
}

std::optional<DataLake::TableMetadata> DatabaseDataLake::tryGetNewTableMetadata(
    const DatabaseDataLakeSettings & settings,
    const DataLake::ICatalog & catalog,
    const String & name) const
{
    const auto [namespace_name, table_name] = DataLake::parseTableName(name);

    auto location = catalog.getDefaultTableLocation(namespace_name, table_name);
    if (!location)
        return std::nullopt;

    /// A catalog can report a placeholder instead of a location, e.g. Databricks reports `not_used` for a schema of managed tables.
    if (!location->contains("://"))
    {
        LOG_DEBUG(log, "Ignoring location {} reported by the catalog for new table {}: it is not a URI", *location, name);
        return std::nullopt;
    }

    LOG_DEBUG(log, "Location assigned by the catalog for new table {}: {}", name, *location);

    auto table_metadata = DataLake::TableMetadata().withLocation();
    if (settings[DatabaseDataLakeSetting::force_add_bucket])
        table_metadata.withForceAddBucket();
    table_metadata.setLocation(*location);
    return table_metadata;
}

Exception DatabaseDataLake::cannotTellNewTableLocation(const String & name) const
{
    return Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Catalog of database {} cannot tell where table {} has to be created. "
        "Specify the location in the table engine arguments explicitly",
        backQuoteIfNeed(getDatabaseName()), name);
}

void DatabaseDataLake::checkStorageTypeMatchesEngine(
    const String & name, DatabaseDataLakeStorageType engine_type, DatabaseDataLakeStorageType catalog_type) const
{
    if (catalog_type != engine_type)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Catalog of database {} places table {} in {}, while its table engine writes to {}. "
            "Use the table engine variant for {}",
            backQuoteIfNeed(getDatabaseName()), name, catalog_type, engine_type, catalog_type);
}

static std::optional<String> chooseTableEngineName(DataLake::DataLakeTableFormat table_format, DatabaseDataLakeStorageType storage_type)
{
    if (table_format == DataLake::DataLakeTableFormat::ICEBERG)
    {
        switch (storage_type)
        {
            case DatabaseDataLakeStorageType::S3:
                return IcebergS3Definition::storage_engine_name;
            case DatabaseDataLakeStorageType::Azure:
                return IcebergAzureDefinition::storage_engine_name;
            case DatabaseDataLakeStorageType::HDFS:
                return IcebergHDFSDefinition::storage_engine_name;
            case DatabaseDataLakeStorageType::Local:
                return IcebergLocalDefinition::storage_engine_name;
            case DatabaseDataLakeStorageType::Other:
                break;
        }
    }
    else if (table_format == DataLake::DataLakeTableFormat::DELTA)
    {
        switch (storage_type)
        {
            case DatabaseDataLakeStorageType::S3:
                return DeltaLakeDefinition::storage_engine_name;
            case DatabaseDataLakeStorageType::Azure:
                return DeltaLakeAzureDefinition::storage_engine_name;
            case DatabaseDataLakeStorageType::Local:
                return DeltaLakeLocalDefinition::storage_engine_name;
            case DatabaseDataLakeStorageType::HDFS:
            case DatabaseDataLakeStorageType::Other:
                break;
        }
    }
    return std::nullopt;
}

String DatabaseDataLake::getDefaultTableEngineName(const String & name) const
{
    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    auto catalog = getCatalog();
    const auto namespace_name = DataLake::parseTableName(name).first;

    auto table_metadata = tryGetNewTableMetadata(settings, *catalog, name);
    const auto catalog_storage_type = catalog->getStorageType();
    if (!table_metadata && !catalog_storage_type)
    {
        if (!catalog->assignsLocationToNewNamespaces())
            throw cannotTellNewTableLocation(name);

        catalog->createNamespaceIfNotExists(namespace_name);
        table_metadata = tryGetNewTableMetadata(settings, *catalog, name);
        if (!table_metadata)
            throw cannotTellNewTableLocation(name);
    }

    const auto table_format = table_metadata ? catalog->getTableFormat(*table_metadata) : catalog->getTableFormat(DataLake::TableMetadata());
    const auto storage_type = table_metadata ? table_metadata->getStorageType() : *catalog_storage_type;

    if (auto engine_name = chooseTableEngineName(table_format, storage_type))
        return *engine_name;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Cannot choose a table engine for table {} in database {}: its catalog creates {} tables in {}. "
        "Specify the table engine explicitly",
        name, backQuoteIfNeed(getDatabaseName()), table_format, storage_type);
}

ASTs DatabaseDataLake::getEngineArgsForNewTable(const String & name, ObjectStorageType engine_storage_type) const
{
    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    auto catalog = getCatalog();
    const auto namespace_name = DataLake::parseTableName(name).first;
    const auto engine_type = toDataLakeStorageType(engine_storage_type);

    auto table_metadata = tryGetNewTableMetadata(settings, *catalog, name);
    if (!table_metadata)
    {
        if (const auto catalog_storage_type = catalog->getStorageType())
            checkStorageTypeMatchesEngine(name, engine_type, *catalog_storage_type);

        if (!catalog->assignsLocationToNewNamespaces())
            throw cannotTellNewTableLocation(name);

        catalog->createNamespaceIfNotExists(namespace_name);
        table_metadata = tryGetNewTableMetadata(settings, *catalog, name);
        if (!table_metadata)
            throw cannotTellNewTableLocation(name);
    }

    checkStorageTypeMatchesEngine(name, engine_type, table_metadata->getStorageType());

    auto engine_args = buildTableEngineArgs(settings, *catalog, *table_metadata, /* lightweight */false);

    const bool catalog_manages_provider_chain = catalogManagesProviderChain(*catalog);
    if (engine_args.args.size() == 1 && catalog_manages_provider_chain)
    {
        if (auto static_credentials = DataLake::tryGetStaticStorageCredentials(engine_args.storage_type, settings))
            DataLake::addCredentialsToEngineArgs(engine_args.args, *static_credentials);
    }

    if (engine_args.args.size() == 1 && !catalogConfiguresStorageAccess(*catalog)
        && (settings[DatabaseDataLakeSetting::vended_credentials].value || catalog_manages_provider_chain))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot create table {} in database {} without table engine arguments: the database takes storage credentials "
            "from the catalog, which is not supported for new tables yet. Specify storage credentials in the database "
            "engine arguments or settings, or the location and credentials in the table engine arguments",
            name, backQuoteIfNeed(getDatabaseName()));

    return engine_args.args;
}

SettingsChanges DatabaseDataLake::getSettingsForTables() const
{
    /// The same settings as for the tables that `tryGetTableImpl` builds.
    return database_settings.get()->getTableSettingsChanges();
}

/// Returns the storage type of an Iceberg table engine, or nullopt if the engine is not Iceberg.
static std::optional<DatabaseDataLakeStorageType> getIcebergEngineStorageType(const String & engine_name)
{
    if (engine_name == IcebergDefinition::storage_engine_name || engine_name == IcebergS3Definition::storage_engine_name)
        return DatabaseDataLakeStorageType::S3;
    if (engine_name == IcebergAzureDefinition::storage_engine_name)
        return DatabaseDataLakeStorageType::Azure;
    if (engine_name == IcebergHDFSDefinition::storage_engine_name)
        return DatabaseDataLakeStorageType::HDFS;
    if (engine_name == IcebergLocalDefinition::storage_engine_name)
        return DatabaseDataLakeStorageType::Local;
    return std::nullopt;
}

/// `DataLakeConfiguration::fromDisk` authorizes a table on a `disk`, but `getConfiguration` and the conversion of a GCS
/// location read the disk before it and report its backend, bucket and key prefix in errors. Callers run these checks
/// first, so that a caller who may not use the disk learns nothing of it.
static void checkTableDiskIsAllowed(const DataLakeStorageSettings & storage_settings, const ContextPtr & context)
{
    const auto & disk_setting = storage_settings[DataLakeStorageSetting::disk];
    if (!disk_setting.changed)
        return;

    if (!Context::getGlobalContextInstance()->getAllowedDisksForTableEngines().contains(disk_setting.value))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Disk '{}' is not allowed for usage in storage engines. The list of allowed disks is defined by server setting "
            "`allowed_disks_for_table_engines`", disk_setting.value);
    DiskFromAST::ensureDiskIsAllowed(context->getDisk(disk_setting.value), context, /* check_remote_hosts */ true);
}

void DatabaseDataLake::checkInheritedEngineArguments(
    const DatabaseDataLakeSettings & settings,
    const DataLake::ICatalog & catalog,
    const DataLake::TableMetadata & new_table_metadata,
    ContextPtr context_) const
{
    /// The same arguments and configuration as `tryGetTableImpl` uses to load the table once it is created. The table has
    /// no credentials from the catalog yet, so the check is `lightweight`: credentials do not change how the format
    /// and compression arguments are parsed.
    auto table_engine_args = buildTableEngineArgs(settings, catalog, new_table_metadata, /* lightweight */ true);

    auto storage_settings = std::make_shared<DataLakeStorageSettings>();
    storage_settings->loadFromSettingsChanges(settings.allChanged());
    checkTableDiskIsAllowed(*storage_settings, context_);
    const auto configuration = getConfiguration(table_engine_args.storage_type, storage_settings, DataLake::DataLakeTableFormat::ICEBERG);

#if USE_AWS_S3 && USE_GOOGLE_CLOUD
    /// A table on a native GCS disk takes none of these arguments: `tryGetTableImpl` passes it only its path on the disk.
    if (configuration->getType() == ObjectStorageType::GCS)
        return;
#endif

    ContextMutablePtr context_copy = Context::createCopy(context_);
    Settings settings_copy = context_copy->getSettingsCopy();
    settings_copy[Setting::use_hive_partitioning] = false;
    settings_copy[Setting::iceberg_list_only_v_prefixed_metadata_files] = false;
    context_copy->setSettings(settings_copy);

    applyCatalogSpecificConfiguration(*configuration);

    StorageObjectStorageConfiguration::initialize(
        *configuration,
        table_engine_args.args,
        context_copy,
        /* with_table_structure */ false,
        /* table_id */ nullptr,
        LoadingStrictnessLevel::CREATE);
}

StoragePtr DatabaseDataLake::maybeCreateTableInExternalCatalog(ContextPtr context_, const ASTCreateQuery & create, const ColumnsDescription & columns) const
{
    /// Views and dictionaries have no table engine.
    if (!create.storage || !create.storage->engine)
        return nullptr;
    const auto & engine = *create.storage->engine;

    const auto engine_storage_type = getIcebergEngineStorageType(engine.name);
    if (!engine_storage_type)
        return nullptr;

    auto catalog = getCatalog();

    /// Checked before the storage factory writes the first metadata file of the table, also for an explicit location.
    if (typeid_cast<const DataLake::UnityCatalog *>(catalog.get()))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot create Iceberg table {} in database {}: the Unity catalog with `use_unity_catalog_v2 = 0` holds only DeltaLake tables. "
            "Set `use_unity_catalog_v2 = 1` to create Iceberg tables",
            create.getTable(), backQuoteIfNeed(getDatabaseName()));

    /// If there are engine arguments, they specify the location. In such cases the storage factory creates the table.
    if (engine.arguments && !engine.arguments->children.empty())
    {
        /// The storage factory publishes the table in the catalog, but this database reads it back with the engine
        /// arguments inherited from the database definition, not with the ones given here. Validate them first,
        /// so that a rejected database definition does not get a table that it can neither read nor drop.
        if (table_definition_mode == LoadingStrictnessLevel::CREATE)
        {
            const auto settings_version = database_settings.get();
            const DatabaseDataLakeSettings & settings = *settings_version;

            /// The arguments are parsed according to the storage type, the value of the location does not matter.
            /// Take the location the catalog would assign, if it is on the same storage as the table engine writes to.
            /// Otherwise the arguments are validated when the created table is loaded.
            /// A failed lookup (e.g. Glue `GetDatabase` denied) fails the `CREATE`: skipping the check would publish
            /// a table that may be unreadable and undroppable, so it must not be skipped silently.
            const auto new_table_metadata = tryGetNewTableMetadata(settings, *catalog, create.getTable());
            if (new_table_metadata)
            {
                auto storage_type = catalog->getStorageType();
                if (!storage_type)
                    storage_type = DataLake::tryParseStorageTypeFromString(new_table_metadata->getLocation());
                if (storage_type == engine_storage_type)
                    checkInheritedEngineArguments(settings, *catalog, *new_table_metadata, context_);
            }
        }
        return nullptr;
    }

    if (!catalog->writesInitialMetadata())
        return nullptr;

    /// The storage factory does not create this table, so run its engine checks here. Otherwise the catalog request
    /// would silently drop clauses such as `TTL` that the engine does not support.
    StorageFactory::instance().checkEngineFeatures(create, columns, LoadingStrictnessLevel::CREATE, context_);

    const auto & name = create.getTable();

    /// A new table has no data files to infer the schema from.
    if (columns.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot create table {} in database {} without a column list: the table does not exist yet, so there is no data to infer the schema from",
            name, backQuoteIfNeed(getDatabaseName()));

    /// The catalog schema keeps only names and types, so a special column would become an ordinary one.
    if (!columns.hasOnlyOrdinary())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Special columns like MATERIALIZED, ALIAS or EPHEMERAL are not supported when the catalog of database {} creates table {}",
            backQuoteIfNeed(getDatabaseName()), name);

    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    const auto [namespace_name, table_name] = DataLake::parseTableName(name);

    /// The engine arguments that the table inherits from a database definition supplied in this server run are
    /// validated as a fresh definition (see `table_definition_mode`). Check them before the catalog creates the table,
    /// because the catalog publishes the table at once, and a failed `CREATE TABLE` cannot safely remove it afterwards:
    /// another client of the catalog may already use it. Parsing the arguments needs the location of the table.
    const bool check_inherited_engine_arguments = table_definition_mode == LoadingStrictnessLevel::CREATE;

    /// Verify the engine and catalog have the same storage type. Without a catalog-wide location, the namespace location tells it.
    std::optional<DataLake::TableMetadata> new_table_metadata;
    const auto catalog_storage_type = catalog->getStorageType();
    if (catalog_storage_type)
        checkStorageTypeMatchesEngine(name, *engine_storage_type, *catalog_storage_type);

    if (!catalog_storage_type || check_inherited_engine_arguments)
    {
        new_table_metadata = tryGetNewTableMetadata(settings, *catalog, name);
        if (!new_table_metadata && catalog->assignsLocationToNewNamespaces())
        {
            /// The namespace location appears only once the namespace exists.
            catalog->createNamespaceIfNotExists(namespace_name);
            new_table_metadata = tryGetNewTableMetadata(settings, *catalog, name);
        }

        if (new_table_metadata && !catalog_storage_type)
            checkStorageTypeMatchesEngine(name, *engine_storage_type, new_table_metadata->getStorageType());
    }

    /// If the catalog assigns the location only on creation, the arguments are validated when the created table is loaded.
    if (check_inherited_engine_arguments && new_table_metadata)
        checkInheritedEngineArguments(settings, *catalog, *new_table_metadata, context_);

    auto storage_settings = std::make_shared<DataLakeStorageSettings>();
    storage_settings->loadFromSettingsChanges(settings.getTableSettingsChanges());
    /// Other databases keep table settings in the `.sql` file with the create query. This database has no such file,
    /// and the catalog does not store ClickHouse settings, so reject any queries that specify them.
    if (create.storage->settings)
    {
        for (const auto & change : create.storage->settings->changes)
            /// `iceberg_format_version` is an exception because it goes into the create request sent to the catalog.
            if (change.name != "iceberg_format_version")
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Table setting {} is not supported when the catalog of database {} creates table {}. "
                    "Only `iceberg_format_version` is applied",
                    change.name, backQuoteIfNeed(getDatabaseName()), name);
        storage_settings->loadFromQuery(*create.storage->settings);
    }

    /// The create request carries only `PARTITION BY` and `ORDER BY`.
    if (create.storage->primary_key || create.storage->sample_by)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "PRIMARY KEY and SAMPLE BY clauses are not supported when the catalog of database {} creates table {}. "
            "Specify the location in the table engine arguments to use them",
            backQuoteIfNeed(getDatabaseName()), name);

    ASTPtr partition_by;
    if (create.storage->partition_by)
        partition_by = create.storage->partition_by->clone();
    ASTPtr order_by;
    if (create.storage->order_by)
        order_by = create.storage->order_by->clone();

    /// Build JSON for the CreateTable request to the catalog. It includes schema, specs, and properties, but not location.
    auto metadata_object = Iceberg::createEmptyMetadataFile(
        /* path_location */ "", columns, partition_by, order_by, context_, (*storage_settings)[DataLakeStorageSetting::iceberg_format_version]).first;
    Iceberg::setMetadataCompressionCodecProperty(metadata_object, context_);

    catalog->createNamespaceIfNotExists(namespace_name);
    catalog->createTableAtDefaultLocation(namespace_name, table_name, metadata_object);
    LOG_DEBUG(log, "Created table {} in the catalog of database {}", name, backQuoteIfNeed(getDatabaseName()));

    auto storage = tryGetTableImpl(name, context_, /* lightweight */ false, /* ignore_if_not_iceberg */ false);

    if (!storage)
        throw Exception(
            ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Table {} was created in the catalog of database {}, but the catalog does not return it",
            name, backQuoteIfNeed(getDatabaseName()));

    return storage;
}

bool DatabaseDataLake::empty() const
{
    return getCatalog()->empty();
}

bool DatabaseDataLake::isTableExist(const String & name, ContextPtr /* context_ */) const
{
    /// an existence probe must not throw on a name without a namespace
    const auto parsed = DataLake::tryParseTableName(name);
    if (!parsed)
        return false;
    const auto & [namespace_name, table_name] = *parsed;
    const auto catalog = getCatalog();
    if (catalog->existsTable(namespace_name, table_name))
        return true;
    return catalog->supportsViews() && catalog->tryGetViewMetadata(namespace_name, table_name) != nullptr;
}

StoragePtr DatabaseDataLake::tryGetTable(const String & name, ContextPtr context_)  const
{
    if (auto table = tryGetTableImpl(name, context_, false, false))
        return table;
    /// Tables and views share the names of a catalog, so a name that is not a table may be a view.
    return tryGetViewImpl(name, context_, /*check_references*/ true);
}

StoragePtr DatabaseDataLake::tryGetViewImpl(const String & name, ContextPtr context_, bool check_references) const
{
    const auto catalog = getCatalog();
    if (!catalog->supportsViews())
        return nullptr;

    /// a lookup must not throw on a name without a namespace, like `tryGetTableImpl`
    const auto parsed = DataLake::tryParseTableName(name);
    if (!parsed)
        return nullptr;
    const auto & [namespace_name, view_name] = *parsed;
    const auto metadata = catalog->tryGetViewMetadata(namespace_name, view_name);
    if (!metadata)
        return nullptr;

    auto definition = buildViewDefinition(*metadata, name, context_);
    if (check_references && definition.inner_query)
    {
        try
        {
            std::vector<String> chain{name};
            checkViewReferences(*catalog, chain, definition.referenced_tables, context_);
        }
        catch (const Exception & e)
        {
            /// Like an error in the SQL of the view: the view keeps its columns, and its query throws when it is run.
            if (e.code() != ErrorCodes::INFINITE_LOOP && e.code() != ErrorCodes::TOO_DEEP_RECURSION)
                throw;
            definition.query = makeIcebergViewErrorQuery(e.message(), context_);
        }
    }

    auto create_query = make_intrusive<ASTCreateQuery>();
    create_query->setDatabase(getDatabaseName());
    create_query->setTable(name);
    create_query->is_ordinary_view = true;
    create_query->set(create_query->select, definition.query);

    const auto comment = metadata->properties.find("comment");
    return std::make_shared<StorageView>(
        StorageID(getDatabaseName(), name),
        *create_query,
        ColumnsDescription(definition.columns),
        comment == metadata->properties.end() ? "" : comment->second);
}

IcebergViewDefinition
DatabaseDataLake::buildViewDefinition(const Iceberg::ViewMetadata & metadata, const String & name, ContextPtr context_) const
{
    const auto settings_version = database_settings.get();
    const String timezone = (*settings_version)[DatabaseDataLakeSetting::iceberg_timezone_for_timestamptz];
    return buildIcebergViewDefinition(metadata, getDatabaseName(), name, timezone, context_);
}

void DatabaseDataLake::checkViewReferences(
    const DataLake::ICatalog & catalog, std::vector<String> & chain, const std::vector<String> & referenced_tables, ContextPtr context_) const
{
    const UInt64 max_depth = context_->getSettingsRef()[Setting::max_iceberg_view_depth];
    for (const auto & name : referenced_tables)
    {
        if (std::ranges::find(chain, name) != chain.end())
            throw Exception(
                ErrorCodes::INFINITE_LOOP, "Iceberg view `{}` refers to itself: {} -> {}", name, fmt::join(chain, " -> "), name);

        const auto [namespace_name, view_name] = DataLake::parseTableName(name);
        const auto metadata = catalog.tryGetViewMetadata(namespace_name, view_name);
        /// A table, or nothing: a missing table is reported when the query runs.
        if (!metadata)
            continue;

        if (chain.size() >= max_depth)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Iceberg views are nested deeper than allowed by the setting `max_iceberg_view_depth` ({}): {} -> {}",
                max_depth,
                fmt::join(chain, " -> "),
                name);

        const auto definition = buildViewDefinition(*metadata, name, context_);
        chain.push_back(name);
        checkViewReferences(catalog, chain, definition.referenced_tables, context_);
        chain.pop_back();
    }
}

void DatabaseDataLake::evictStatefulTable(const String & name) const
{
    StoragePtr storage;
    {
        std::lock_guard lock(stateful_tables_mutex);
        auto it = stateful_tables.find(name);
        if (it == stateful_tables.end())
            return;
        storage = std::move(it->second.storage);
        stateful_tables.erase(it);
        ++stateful_tables_shutting_down;
    }
    SCOPE_EXIT(finishStatefulTablesShutdown(1));
    storage->shutdown(/*is_drop*/ false);
}

void DatabaseDataLake::finishStatefulTablesShutdown(size_t count) const
{
    {
        std::lock_guard lock(stateful_tables_mutex);
        stateful_tables_shutting_down -= count;
    }
    stateful_tables_shut_down.notify_all();
}

StoragePtr DatabaseDataLake::tryGetTableImpl(
    const String & name, ContextPtr context_, bool lightweight, bool ignore_if_not_iceberg, bool use_stateful_tables) const
{
    auto parsed = DataLake::tryParseTableName(name);
    if (!parsed)
        return nullptr;

    auto [namespace_name, table_name] = *parsed;

    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    auto catalog = getCatalog();
    auto table_metadata = DataLake::TableMetadata().withSchema().withLocation().withDataLakeSpecificProperties();
    if (settings[DatabaseDataLakeSetting::force_add_bucket])
        table_metadata.withForceAddBucket();

    /// This is added to test that lightweight queries like 'SHOW TABLES' dont end up fetching the table
    fiu_do_on(FailPoints::lightweight_show_tables,
    {
        std::this_thread::sleep_for(std::chrono::seconds(10));
    });

    fiu_do_on(FailPoints::datalake_try_get_table_return_nullptr,
    {
        return nullptr;
    });

    /// Simulate a per-table metadata resolution failure (throws), so tests can exercise the
    /// graceful-degradation path in getTablesIteratorWithHint that keeps the table in the
    /// listing with a null storage object instead of aborting the whole scan.
    fiu_do_on(FailPoints::datalake_try_get_table_throw,
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Injected metadata resolution failure for table '{}'", name);
    });

    const bool with_vended_credentials = settings[DatabaseDataLakeSetting::vended_credentials].value;
    if (with_vended_credentials)
        table_metadata = table_metadata.withStorageCredentials();

    if (!catalog->tryGetTableMetadata(namespace_name, table_name, table_metadata))
    {
        evictStatefulTable(name);
        return nullptr;
    }
    if (ignore_if_not_iceberg && !table_metadata.isDefaultReadableTable())
        return nullptr;

    if (!lightweight && !table_metadata.isDefaultReadableTable())
    {
        throw Exception::createRuntime(ErrorCodes::DATALAKE_DATABASE_ERROR, table_metadata.getReasonWhyTableIsUnreadable());
    }

    auto table_engine_args = buildTableEngineArgs(settings, *catalog, table_metadata, lightweight);
    ASTs & args = table_engine_args.args;
    const auto storage_type = table_engine_args.storage_type;

    const auto columns = ColumnsDescription(getTableSchema(*catalog, table_metadata, settings));

    const auto table_endpoint = args[0]->as<ASTLiteral>()->value.safeGet<String>();
    LOG_TEST(log, "Using table endpoint: {}", table_endpoint);

    auto storage_settings = std::make_shared<DataLakeStorageSettings>();
    storage_settings->loadFromSettingsChanges(settings.getTableSettingsChanges());

    String explicit_metadata_location;
    if (auto table_specific_properties = table_metadata.getDataLakeSpecificProperties();
        table_specific_properties.has_value())
    {
        auto metadata_location = table_specific_properties->iceberg_metadata_file_location;
        if (!metadata_location.empty())
        {
            metadata_location = table_metadata.getMetadataLocation(metadata_location);
        }

        (*storage_settings)[DB::DataLakeStorageSetting::iceberg_metadata_file_path] = metadata_location;
        explicit_metadata_location = metadata_location;
    }

    const auto catalog_uuid = table_metadata.getTableUUID();
    const UUID table_uuid = catalog_uuid ? parseFromString<UUID>(*catalog_uuid) : UUIDHelpers::Nil;

    const auto & query_settings = context_->getSettingsRef();

    const auto parallel_replicas_cluster_name = query_settings[Setting::cluster_for_parallel_replicas].toString();
    const auto can_use_parallel_replicas = context_->canReplaceClusterEngineWithClusterVariant();

    const auto is_secondary_query = context_->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY;

    /// A stateful table runs background compaction, which cannot write to the read-only HDFS storage below.
    const bool want_stateful = use_stateful_tables && !lightweight
        && !can_use_parallel_replicas
        && storage_type != DatabaseDataLakeStorageType::HDFS
        && (*storage_settings)[DataLakeStorageSetting::allow_iceberg_compaction]
        && catalog->getTableFormat(table_metadata) == DataLake::DataLakeTableFormat::ICEBERG;
    if (want_stateful)
    {
        StoragePtr cached_storage;
        {
            std::lock_guard lock(stateful_tables_mutex);
            if (auto it = stateful_tables.find(name); it != stateful_tables.end())
            {
                const auto & cached = it->second;
                if (cached.endpoint == table_endpoint && cached.uuid == table_uuid && cached.settings_version == settings_version)
                    cached_storage = cached.storage;
            }
        }
        if (cached_storage)
        {
            /// NOLINT(storage-cast): a storage this database built and cached itself, never a proxy.
            if (auto * object_storage_table = dynamic_cast<StorageObjectStorage *>(cached_storage.get()))
                object_storage_table->getObjectStorageConfiguration()->setExplicitMetadataFilePath(explicit_metadata_location);
            return cached_storage;
        }
        evictStatefulTable(name);
    }
    /// The context `fromDisk` gets: see `context_copy` below.
    checkTableDiskIsAllowed(*storage_settings, want_stateful ? Context::getGlobalContextInstance() : context_);

    const auto configuration = getConfiguration(storage_type, storage_settings, catalog->getTableFormat(table_metadata));

#if USE_AWS_S3 && USE_GOOGLE_CLOUD
    /// The native GCS configuration is only selected for a `disk` (see `getConfiguration`). It takes the
    /// endpoint and the credentials from the disk, so its only argument is the table path relative to the disk.
    if (configuration->getType() == ObjectStorageType::GCS)
        args = ASTs{make_intrusive<ASTLiteral>(
            getGCSDiskRelativeTableLocation(table_endpoint, (*storage_settings)[DataLakeStorageSetting::disk].value))};
#endif

    /// HACK: Hacky-hack to enable lazy load
    ContextMutablePtr context_copy = Context::createCopy(want_stateful ? Context::getGlobalContextInstance() : context_);
    Settings settings_copy = context_copy->getSettingsCopy();
    settings_copy[Setting::use_hive_partitioning] = false;
    settings_copy[Setting::iceberg_list_only_v_prefixed_metadata_files] = false;
    context_copy->setSettings(settings_copy);

    applyCatalogSpecificConfiguration(*configuration);

    /// with_table_structure = false: because there will be
    /// no table structure in table definition AST.
    /// `table_definition_mode`: the engine arguments come verbatim from the `CREATE DATABASE` query, so they
    /// are validated as a fresh definition only when the user supplied the database definition in this server
    /// run; a database replayed from persisted metadata or a backup is a compatibility path.
    StorageObjectStorageConfiguration::initialize(
        *configuration,
        args,
        context_copy,
        /* with_table_structure */ false,
        /* table_id */ nullptr,
        table_definition_mode);

#if USE_HDFS
    if (auto * hdfs_configuration = dynamic_cast<StorageHDFSConfiguration *>(configuration.get()))
    {
        /// HDFS is read with the server's own identity, so require the same `READ ON HDFS` grant as `icebergHDFS`,
        /// matched against the same URI: the HDFS authority, without the path.
        context_->getAccess()->checkAccessWithFilter(
            AccessType::READ,
            toStringSource(AccessTypeObjects::Source::HDFS),
            ITableFunction::normalizeURIForAccessCheck(String(hdfs_configuration->getRawURI())));
        /// Writes reach HDFS through many entrypoints (`INSERT` and its cluster variant, `ALTER`, `OPTIMIZE`, `DROP`...) and
        /// would use the server's own identity, so rather than authorizing each, catalog tables on HDFS are read-only.
        hdfs_configuration->setReadOnly();
    }
#endif

#if USE_AWS_S3
    /// Amazon S3 Tables rejects user-defined object metadata (`x-amz-meta-*`) in its data buckets with
    /// `S3TablesUnsupportedHeader`, so don't stamp the idempotency id on the objects written into its tables.
    /// An explicit `s3_use_idempotency_id` in the query settings still takes precedence on write.
    if (catalog->getCatalogType() == DatabaseDataLakeCatalogType::S3_TABLES)
    {
        if (auto * s3_configuration = dynamic_cast<StorageS3Configuration *>(configuration.get()))
            s3_configuration->s3_settings->request_settings[S3RequestSetting::use_idempotency_id] = false;
    }
#endif

    /// Only the credentials that came from the catalog are refreshed. Static credentials, from the database settings or from the
    /// engine arguments, are authoritative: the catalog must not replace them after an auth error.
    auto credentials_provider = table_engine_args.catalog_credentials_applied ? table_metadata.createStorageCredentialsProvider() : nullptr;

    if (can_use_parallel_replicas && !is_secondary_query && !context_->isSQLSecurityOverriddenBody())
    {
        auto storage_id = StorageID(getDatabaseName(), name, table_uuid);
        auto storage_cluster = std::make_shared<StorageObjectStorageCluster>(
            parallel_replicas_cluster_name,
            configuration,
            configuration->createObjectStorage(context_copy, /* is_readonly */ false, std::move(credentials_provider)),
            storage_id,
            columns,
            ConstraintsDescription{},
            nullptr,
            context_,
            /// Use is_table_function = true,
            /// because this table is actually stateless like a table function.
            /* is_table_function */true,
            getFormatSettings(context_copy),
            catalog);

        if (context_->hasQueryContext() && context_->getSettingsRef()[Setting::log_queries])
            context_->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Storage, storage_cluster->getName());

        storage_cluster->startup();
        return storage_cluster;
    }

    auto result_storage = std::make_shared<StorageObjectStorage>(
        configuration,
        configuration->createObjectStorage(context_copy, /* is_readonly */ false, std::move(credentials_provider)),
        context_copy,
        StorageID(getDatabaseName(), name, table_uuid),
        /* columns */columns,
        /* constraints */ConstraintsDescription{},
        /* comment */"",
        getFormatSettings(context_copy),
        LoadingStrictnessLevel::CREATE,
        catalog,
        /* if_not_exists*/true,
        /* is_datalake_query*/true,
        /* distributed_processing */false,
        /* partition_by */nullptr,
        /* order_by */nullptr,
        /// A normal catalog table is stateless like a table function. A compaction-enabled
        /// (stateful) table is long-lived instead, so it eagerly initializes its metadata and
        /// refreshes it via update() on each access, and can run a background-compaction assignee.
        /* is_table_function */!want_stateful,
        /* lazy_init */!want_stateful);

    /// A replica reads the initiator's tasks only for the table the received query reads, see `isReadOnReplicaForInitiator`.
    result_storage->setHasClusterVariant();

    if (context_->hasQueryContext() && context_->getSettingsRef()[Setting::log_queries])
        context_->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Storage, result_storage->getName());

    if (want_stateful)
    {
        StoragePtr cached_storage;
        bool settings_changed = false;
        {
            std::lock_guard lock(stateful_tables_mutex);
            /// `applySettingsChanges` publishes the new settings before `shutdownStatefulTables` takes the cached tables
            /// under this lock. So the storage is started only under this lock, together with the check of the settings and
            /// with caching it: a storage built with the previous settings is either cached and started before that, and
            /// then shut down there, or never started, so its background jobs do not run after `ALTER DATABASE` returns.
            settings_changed = database_settings.get() != settings_version;
            if (!settings_changed)
            {
                auto [it, inserted] = stateful_tables.emplace(
                    name, StatefulTable{result_storage, table_endpoint, table_uuid, settings_version});
                if (inserted)
                {
                    try
                    {
                        /// Only schedules the background jobs, so it does not hold the lock for long.
                        result_storage->startup();
                    }
                    catch (...)
                    {
                        stateful_tables.erase(it);
                        throw;
                    }
                }
                else
                    cached_storage = it->second.storage;
            }
        }
        /// Our storage was not started in both of these cases, so it needs no shutdown.
        if (settings_changed)
            return tryGetTableImpl(name, context_, lightweight, ignore_if_not_iceberg, use_stateful_tables);
        if (cached_storage)
        {
            /// Lost a race to another query; keep the already-cached storage and drop ours.
            /// NOLINT(storage-cast): a storage this database built and cached itself, never a proxy.
            if (auto * object_storage_table = dynamic_cast<StorageObjectStorage *>(cached_storage.get()))
                object_storage_table->getObjectStorageConfiguration()->setExplicitMetadataFilePath(explicit_metadata_location);
            return cached_storage;
        }
    }

    return result_storage;
}

void DatabaseDataLake::createTable(
    ContextPtr /*context_*/,
    const String & name,
    const StoragePtr & table,
    const ASTPtr & /*query*/)
{
    /// Tables are read back from the catalog, so only data lake tables can be created here.
    if (!table->isDataLake())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot create table {} with engine {} in database {}: a {} database can hold only data lake tables",
            backQuoteIfNeed(name), table->getName(), backQuoteIfNeed(getDatabaseName()), getEngineName());
}

void DatabaseDataLake::dropTable( /// NOLINT
    ContextPtr context_,
    const String & name,
    bool /*sync*/)
{
    evictStatefulTable(name);

    auto table = tryGetTableImpl(name, context_, /*lightweight*/ false, /*ignore_if_not_iceberg*/ false, /*use_stateful_tables*/ false);
    if (table)
    {
        table->drop();
        return;
    }

    const auto catalog = getCatalog();
    const auto [namespace_name, view_name] = DataLake::parseTableName(name);
    if (catalog->supportsViews() && catalog->tryGetViewMetadata(namespace_name, view_name))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot drop {}: dropping Iceberg views is not supported", name);
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot drop table {} because it does not exist", name);
}

DatabaseTablesIteratorPtr DatabaseDataLake::getTablesIterator(
    ContextPtr context_,
    const FilterByNameFunction & filter_by_table_name,
    bool skip_not_loaded) const
{
    /// General-purpose iterator. Consumers such as StorageMerge dereference the storage
    /// object of every row unconditionally, so a null-storage row would hang or crash them.
    /// Keep the original contract: propagate the error when metadata access is required,
    /// otherwise drop the unresolved table. Null-storage rows are confined to
    /// getTablesIteratorWithHint (system.tables), which null-guards every consumer.
    return getTablesIteratorImpl(
        context_, filter_by_table_name, skip_not_loaded, /*tables_filter*/ {}, /*keep_unresolved_tables*/ false);
}

DatabaseTablesIteratorPtr DatabaseDataLake::getTablesIteratorWithHint(
    ContextPtr context_,
    const FilterByNameFunction & filter_by_table_name,
    bool skip_not_loaded,
    const TablesFilter & tables_filter) const
{
    /// system.tables path: keep a row for a table whose metadata cannot be resolved, with a
    /// null storage object, so metadata-dependent columns degrade to defaults instead of the
    /// whole scan aborting. StorageSystemTables null-guards every storage-dependent column.
    return getTablesIteratorImpl(
        context_, filter_by_table_name, skip_not_loaded, tables_filter, /*keep_unresolved_tables*/ true);
}

DatabaseTablesIteratorPtr DatabaseDataLake::getTablesIteratorImpl(
    ContextPtr context_,
    const FilterByNameFunction & filter_by_table_name,
    bool /*skip_not_loaded*/,
    const TablesFilter & tables_filter,
    bool keep_unresolved_tables) const
{
    Tables tables;
    DataLake::CatalogTables catalog_tables;

    /// Do not throw here, because this might be, for example, a query to system.tables.
    /// It must not fail on case of some datalake error.
    try
    {
        fiu_do_on(FailPoints::datalake_get_tables_throw,
        {
            throw Exception(ErrorCodes::DATALAKE_DATABASE_ERROR, "Injected catalog listing failure");
        });

        catalog_tables = getCatalog()->getTables(toCatalogTableNameFilter(tables_filter));
    }
    catch (...)
    {
        if (context_->getSettingsRef()[Setting::show_data_lake_catalogs_in_system_tables])
            throw;
        /// Debug level: an error-level entry is forwarded to the client as an error of this query, which succeeds.
        /// A direct log leaves the exception unmarked, so `~Exception` still escalates an important error code.
        LOG_DEBUG(log, "Cannot list the tables of the DataLakeCatalog database: {}", getCurrentExceptionMessage(/* with_stacktrace = */ true));
    }

    /// Skip tables ClickHouse cannot read (Delta/raw files in mixed catalogs like Glue/Unity)
    /// and apply the name filter once, matching getLightweightTablesIterator (SHOW TABLES).
    /// The catalog listing is scoped by namespace at best, so drop the names the query cannot
    /// ask for here too - each surviving name costs a per-table metadata fetch below.
    const auto iceberg_tables = getVisibleTableNames(catalog_tables, combineFilters(filter_by_table_name, tables_filter));

    UnorderedSetWithMemoryTracking<String> iceberg_views;
    for (const auto & catalog_table : catalog_tables)
    {
        if (catalog_table.is_view)
            iceberg_views.insert(catalog_table.name);
    }

    auto & pool = Context::getGlobalContextInstance()->getIcebergCatalogThreadpool();

    std::vector<std::shared_ptr<std::promise<StoragePtr>>> promises;
    std::vector<std::future<StoragePtr>> futures;
    for (const auto & table_name : iceberg_tables)
    {
        try
        {
            promises.emplace_back(std::make_shared<std::promise<StoragePtr>>());
            futures.emplace_back(promises.back()->get_future());

            pool.scheduleOrThrow(
                [this, table_name, context_, keep_unresolved_tables, is_view = iceberg_views.contains(table_name), promise=promises.back()]() mutable
                {
                    StoragePtr storage = nullptr;
                    try
                    {
                        LOG_INFO(log, "Get table information for table {}", table_name);
                        /// Tables marked unreadable at metadata time are skipped, not an error;
                        /// direct access still reports the reason.
                        if (is_view)
                            storage = tryGetViewImpl(table_name, context_, /*check_references*/ false);
                        else
                            storage = tryGetTableImpl(table_name, context_, /*lightweight*/ false, /*ignore_if_not_iceberg*/ true);
                    }
                    catch (...)
                    {
                        if (context_->getSettingsRef()[Setting::database_datalake_require_metadata_access])
                        {
                            auto error_code = getCurrentExceptionCode();
                            auto error_message = getCurrentExceptionMessage(true, false, true, true);
                            if (keep_unresolved_tables)
                            {
                                /// system.tables path: a single table's metadata failing to
                                /// resolve must not abort the whole listing nor silently omit
                                /// the table. Keep a row for it with a null storage object;
                                /// metadata-dependent columns come back as defaults/NULL. Direct
                                /// access (SELECT ... FROM db.table) still surfaces the real error.
                                LOG_WARNING(
                                    log,
                                    "Received error {} while fetching table metadata for existing table '{}'. "
                                    "Keeping it in the listing with unresolved metadata. Error: {}",
                                    error_code,
                                    table_name,
                                    error_message);
                            }
                            else
                            {
                                /// General-purpose path: consumers dereference the storage
                                /// unconditionally, so propagate the error rather than hand
                                /// them a null-storage row.
                                auto enhanced_message = fmt::format(
                                    "Received error {} while fetching table metadata for existing table '{}'. "
                                    "If you want this error to be ignored, use database_datalake_require_metadata_access=0. Error: {}",
                                    error_code,
                                    table_name,
                                    error_message);
                                promise->set_exception(std::make_exception_ptr(Exception::createRuntime(
                                    error_code,
                                    enhanced_message)));
                                return;
                            }
                        }
                        else
                            tryLogCurrentException(log, fmt::format("Ignoring table {}", table_name));
                    }
                    promise->set_value(storage);
                });
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to schedule task");
            pool.wait();

            throw;
        }
    }

    for (const auto & future : futures)
        future.wait();

    size_t future_index = 0;
    for (const auto & table_name : iceberg_tables)
    {
        /// futures[future_index].get() rethrows for the general-purpose path when metadata
        /// access is required (see the per-table catch above), preserving the original
        /// abort-on-error contract for consumers that dereference the storage unconditionally.
        auto table_ptr = futures[future_index].get();
        future_index++;

        /// For the system.tables path keep a row even when the storage could not be resolved
        /// (table_ptr is null), so the table still shows up with default/NULL metadata columns
        /// instead of being dropped or aborting the scan. For every other consumer drop the
        /// unresolved table (require_metadata_access=0 case) to keep the iterator's contract
        /// that every row has a valid storage object.
        if (!keep_unresolved_tables && !table_ptr)
            continue;

        [[maybe_unused]] bool inserted = tables.emplace(table_name, table_ptr).second;
        chassert(inserted);
    }
    ProfileEvents::increment(ProfileEvents::DatabaseTablesEnumerated, tables.size());
    return std::make_unique<DatabaseTablesSnapshotIterator>(tables, getDatabaseName());
}

std::vector<LightWeightTableDetails> DatabaseDataLake::getLightweightTablesIterator(
    ContextPtr context_,
    const FilterByNameFunction & filter_by_table_name,
    bool skip_not_loaded) const
{
    return getLightweightTablesIteratorWithHint(context_, filter_by_table_name, skip_not_loaded, /*tables_filter*/ {});
}

std::vector<LightWeightTableDetails> DatabaseDataLake::getLightweightTablesIteratorWithHint(
    ContextPtr context_,
    const FilterByNameFunction & filter_by_table_name,
    bool /*skip_not_loaded*/,
    const TablesFilter & tables_filter) const
{
    DataLake::CatalogTables catalog_tables;
    std::vector<LightWeightTableDetails> result;

    /// Do not throw here, because this might be, for example, a query to system.tables.
    /// It must not fail on case of some datalake error.
    try
    {
        fiu_do_on(FailPoints::datalake_get_tables_throw,
        {
            throw Exception(ErrorCodes::DATALAKE_DATABASE_ERROR, "Injected catalog listing failure");
        });

        catalog_tables = getCatalog()->getTables(toCatalogTableNameFilter(tables_filter));
    }
    catch (...)
    {
        if (context_->getSettingsRef()[Setting::show_data_lake_catalogs_in_system_tables])
            throw;
        LOG_DEBUG(log, "Cannot list the tables of the DataLakeCatalog database: {}", getCurrentExceptionMessage(/* with_stacktrace = */ true));
    }

    for (auto & name : getVisibleTableNames(catalog_tables, combineFilters(filter_by_table_name, tables_filter)))
        result.emplace_back(std::move(name));

    ProfileEvents::increment(ProfileEvents::DatabaseTablesEnumerated, result.size());
    return result;
}

VectorWithMemoryTracking<String> DatabaseDataLake::getAllTableNames(ContextPtr /*context*/) const
{
    VectorWithMemoryTracking<String> result;

    /// Do not throw here, because this is called from the typo-hint path
    /// (IDatabase::getTable -> TableNameHints -> getAllRegisteredNames) which
    /// must not fail even when the catalog is temporarily unreachable.
    try
    {
        DataLake::CatalogTables tables = getCatalog()->getTables();
        result.reserve(tables.size());
        for (auto & table : tables)
        {
            /// Only suggest tables ClickHouse can actually read.
            if (!table.is_readable)
                continue;
            result.push_back(std::move(table.name));
        }
    }
    catch (...)
    {
        LOG_DEBUG(log, "Cannot list the tables of the DataLakeCatalog database: {}", getCurrentExceptionMessage(/* with_stacktrace = */ true));
    }

    return result;
}

ASTPtr DatabaseDataLake::getCreateDatabaseQueryImpl() const
{
    const auto & create_query = make_intrusive<ASTCreateQuery>();
    create_query->setDatabase(database_name);
    create_query->set(create_query->storage, parseDatabaseEngineDefinition(database_engine_definition));
    create_query->uuid = db_uuid;
    if (!comment.empty())
        create_query->set(create_query->comment, make_intrusive<ASTLiteral>(comment));
    return create_query;
}

void DatabaseDataLake::checkDatabase() const
{
    auto catalog = getCatalog();
    /// This function checks if we can access catalog and get tables list.
    /// We do not check if there are tables in catalog, because even if catalog is empty, it still can be valid and working.
    std::ignore = catalog->empty();


    LOG_TEST(log, "Database '{}' is OK", getDatabaseName());
}

void DatabaseDataLake::checkMetadataFilenameAvailability(const String & table_name) const
{
    /// runs before storage creation on CREATE, before any object-storage write,
    /// validate the name so no side effect can target an unrepresentable table
    if (!DataLake::tryParseTableName(table_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table name {} must be namespace-qualified (namespace.table)", backQuote(table_name));
}

void DatabaseDataLake::applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr /*query_context*/)
{
    const auto current_settings = database_settings.get();

    /// The database applies the table settings to its tables itself, so they can change for any catalog type, and the
    /// catalog does not get them. Except `disk`, which the database checks against the other settings only when it is
    /// created (see `validateSettings`), so it is left to the catalog, which does not allow to change it.
    SettingsChanges catalog_settings_changes;
    bool table_settings_changed = false;
    for (const auto & change : settings_changes)
    {
        DatabaseDataLakeSettings::checkCanBeSetForDatabase(change.name);
        if (DatabaseDataLakeSettings::isDatabaseAndTableSetting(change.name)
            && change.name != DatabaseDataLakeSettings::getSettingName(DatabaseDataLakeSetting::disk))
            table_settings_changed = true;
        else
            catalog_settings_changes.push_back(change);
    }

    /// This check in some sense duplicate check in ICatalog, because it's a valid case when
    /// catalog can be unitilized here, and we actually use alter to "resurrect it". For example provide
    /// proper credentials with settings.
    if (!catalog_settings_changes.empty())
        DataLake::CatalogSettingsAlterValidatorFactory::instance().validate(*current_settings, catalog_settings_changes);

    auto new_settings = std::make_unique<DatabaseDataLakeSettings>(*current_settings);
    new_settings->applyChanges(settings_changes);

    /// Switching the Unity implementation replaces the catalog object rather than altering it in place.
    const bool implementation_changed = (*new_settings)[DatabaseDataLakeSetting::use_unity_catalog_v2].value
        != (*current_settings)[DatabaseDataLakeSetting::use_unity_catalog_v2].value;

    ASTPtr new_engine_definition;
    {
        std::lock_guard lock(mutex);
        new_engine_definition = parseDatabaseEngineDefinition(database_engine_definition);
    }
    auto * storage = new_engine_definition->as<ASTStorage>();
    if (!storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database engine definition of database {} is not a storage AST", getDatabaseName());

    if (storage->settings)
    {
        auto & stored_changes = storage->settings->changes;
        for (const auto & change : settings_changes)
        {
            /// A database definition can still use an old name for a table setting.
            const auto name = DataLakeStorageSettings::resolveName(change.name);
            std::erase_if(stored_changes, [&](const auto & prev) { return DataLakeStorageSettings::resolveName(prev.name) == name; });
            stored_changes.push_back(change);
        }
    }
    else
    {
        auto storage_settings_ast = make_intrusive<ASTSetQuery>();
        storage_settings_ast->is_standalone = false;
        storage_settings_ast->changes = settings_changes;
        storage->set(storage->settings, storage_settings_ast);
    }

    /// `use_unity_catalog_v2` is consumed by the database, not by the catalog object, so it is
    /// never handed to the catalog. Re-applying the current value is a metadata-only no-op.
    std::erase_if(
        catalog_settings_changes,
        [](const auto & change)
        { return change.name == DatabaseDataLakeSettings::getSettingName(DatabaseDataLakeSetting::use_unity_catalog_v2); });

    /// Only a catalog built with the current settings is altered. Otherwise the next access builds it with the new settings.
    std::shared_ptr<DataLake::ICatalog> local_catalog_snapshot;
    if (const auto current_catalog = catalog_impl.get();
        !implementation_changed && current_catalog && !current_catalog->isChanged(current_settings))
        local_catalog_snapshot = current_catalog->catalog;

    /// Prepare the new catalog state without publishing it: validation, the eager token
    /// fetch and the config reload may throw, and then nothing has changed yet.
    DataLake::ICatalog::PreparedSettingsChangesPtr prepared_catalog_changes;
    const bool alter_catalog = local_catalog_snapshot && !catalog_settings_changes.empty();
    if (alter_catalog)
        prepared_catalog_changes = local_catalog_snapshot->prepareSettingsChanges(catalog_settings_changes);

    /// Persist the new metadata before publishing anything: if the write fails, the live
    /// state is untouched and matches the old metadata on disk. The create query is built
    /// from the patched definition because the live one is not swapped yet.
    auto new_create_query = make_intrusive<ASTCreateQuery>();
    new_create_query->setDatabase(getDatabaseName());
    new_create_query->set(new_create_query->storage, new_engine_definition);
    new_create_query->uuid = db_uuid;
    if (const auto database_comment = getDatabaseComment(); !database_comment.empty())
        new_create_query->set(new_create_query->comment, make_intrusive<ASTLiteral>(database_comment));
    auto new_engine_definition_text = new_engine_definition->formatWithSecretsOneLine<SecretString>();
    DatabaseCatalog::instance().updateMetadataFile(getDatabaseName(), new_create_query);

    /// Publish. Nothing below throws.
    if (alter_catalog)
        local_catalog_snapshot->commitSettingsChanges(std::move(prepared_catalog_changes));
    database_settings.set(std::move(new_settings));
    {
        std::lock_guard lock(mutex);
        database_engine_definition = std::move(new_engine_definition_text);
    }
    /// The catalog now matches the new settings, so it is kept. Without it, the next access builds the catalog with the
    /// new settings, also if a concurrent query has built one with the previous settings meanwhile.
    if (local_catalog_snapshot)
        catalog_impl.set(std::make_unique<CatalogWithSettings>(CatalogWithSettings{database_settings.get(), local_catalog_snapshot}));

    /// The cached tables with background compaction run with the previous table settings, and a query may not
    /// look them up again, for example once the compaction is disabled. `tryGetTableImpl` does not cache a table
    /// that it built with the previous settings after this.
    if (table_settings_changed)
        shutdownStatefulTables();
}

ASTPtr DatabaseDataLake::getCreateTableQueryImpl(
    const String & name,
    ContextPtr context_,
    bool throw_on_error) const
{
    const auto settings_version = database_settings.get();
    const DatabaseDataLakeSettings & settings = *settings_version;

    auto catalog = getCatalog();
    auto table_metadata = DataLake::TableMetadata().withLocation().withSchema();
    if (settings[DatabaseDataLakeSetting::force_add_bucket])
        table_metadata.withForceAddBucket();

    const auto [namespace_name, table_name] = DataLake::parseTableName(name);

    if (!catalog->tryGetTableMetadata(namespace_name, table_name, table_metadata))
    {
        if (catalog->supportsViews())
        {
            if (const auto view_metadata = catalog->tryGetViewMetadata(namespace_name, table_name))
            {
                if (throw_on_error)
                    return getCreateViewQuery(name, *view_metadata, context_);
                try
                {
                    return getCreateViewQuery(name, *view_metadata, context_);
                }
                catch (...)
                {
                    /// The caller asked for no exception, for example `system.tables` for every table of the database.
                    tryLogCurrentException(log, fmt::format("Cannot build the CREATE query of Iceberg view {}", name), LogsLevel::debug);
                    return {};
                }
            }
        }
        if (throw_on_error)
            throw Exception(ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY, "Table `{}` doesn't exist", name);
        return {};
    }

    auto create_table_query = make_intrusive<ASTCreateQuery>();
    auto table_storage_define = parseDatabaseEngineDefinition(table_engine_definition);

    auto * storage = table_storage_define->as<ASTStorage>();
    if (storage->engine->arguments == nullptr)
    {
        storage->engine->arguments = make_intrusive<ASTExpressionList>();
    }
    storage->engine->setKind(ASTFunction::Kind::TABLE_ENGINE);
    storage->engine->name = String(catalog->getTableEngineName(table_metadata));

    storage->settings = {};

    create_table_query->set(create_table_query->storage, table_storage_define);

    auto columns_declare_list = make_intrusive<ASTColumns>();
    auto columns_expression_list = make_intrusive<ASTExpressionList>();

    columns_declare_list->set(columns_declare_list->columns, columns_expression_list);
    create_table_query->set(create_table_query->columns_list, columns_declare_list);

    create_table_query->setTable(name);
    create_table_query->setDatabase(getDatabaseName());

    auto columns = getTableSchema(*catalog, table_metadata, settings);
    if (columns.empty() && table_metadata.isDefaultReadableTable())
    {
        /// The catalog left the schema to the table storage, which reads it from the table metadata.
        if (auto table = tryGetTableImpl(name, context_, /*lightweight*/ false, /*ignore_if_not_iceberg*/ false, /*use_stateful_tables*/ false))
        {
            auto metadata = table->getInMemoryMetadataPtr(context_, false);
            columns = metadata->getColumns().getOrdinary();
        }
    }

    for (const auto & column_type_and_name : columns)
    {
        LOG_DEBUG(log, "Processing column {}", column_type_and_name.name);
        const auto column_declaration = make_intrusive<ASTColumnDeclaration>();
        column_declaration->name = column_type_and_name.name;
        column_declaration->setType(makeASTDataType(column_type_and_name.type->getName()));
        columns_expression_list->children.emplace_back(column_declaration);
    }

    auto storage_engine_arguments = storage->engine->arguments;
    if (table_metadata.isDefaultReadableTable())
    {
        auto table_endpoint = getStorageEndpointForTable(*catalog, table_metadata);
        if (table_endpoint.starts_with(DataLake::FILE_PATH_PREFIX))
            table_endpoint = table_endpoint.substr(DataLake::FILE_PATH_PREFIX.length());

        LOG_DEBUG(log, "Table endpoint {}", table_endpoint);
        if (storage_engine_arguments->children.empty())
            storage_engine_arguments->children.emplace_back();

        storage_engine_arguments->children[0] = make_intrusive<ASTLiteral>(table_endpoint);
        const auto storage_type = table_metadata.tryGetStorageType();
        if (!settings[DatabaseDataLakeSetting::disk].changed && (!storage_type || !isNonS3StorageType(*storage_type)))
            DataLake::rewriteS3CredentialArguments(storage_engine_arguments->children);
    }
    else
    {
        storage_engine_arguments->children.clear();
    }

    return create_table_query;
}

ASTPtr DatabaseDataLake::getCreateViewQuery(const String & name, const Iceberg::ViewMetadata & metadata, ContextPtr context_) const
{
    const auto definition = buildViewDefinition(metadata, name, context_);

    auto create_query = make_intrusive<ASTCreateQuery>();
    create_query->setDatabase(getDatabaseName());
    create_query->setTable(name);
    create_query->is_ordinary_view = true;

    auto columns_declare_list = make_intrusive<ASTColumns>();
    auto columns_expression_list = make_intrusive<ASTExpressionList>();
    columns_declare_list->set(columns_declare_list->columns, columns_expression_list);
    for (const auto & column : definition.columns)
    {
        const auto column_declaration = make_intrusive<ASTColumnDeclaration>();
        column_declaration->name = column.name;
        column_declaration->setType(makeASTDataType(column.type->getName()));
        columns_expression_list->children.emplace_back(column_declaration);
    }
    create_query->set(create_query->columns_list, columns_declare_list);

    /// The SQL that a query of the view runs, with its tables resolved. A view without SQL that ClickHouse runs shows its SQL
    /// in the comment instead, so that it can still be read.
    String comment;
    if (const auto it = metadata.properties.find("comment"); it != metadata.properties.end())
        comment = it->second;
    if (definition.inner_query)
    {
        create_query->set(create_query->select, definition.inner_query);
    }
    else
    {
        for (const auto & representation : metadata.getCurrentVersion().representations)
        {
            if (const auto * sql = std::get_if<Iceberg::ViewSQLRepresentation>(&representation))
                comment += fmt::format("{}SQL in dialect '{}': {}", comment.empty() ? "" : "\n", sql->dialect, sql->sql);
        }
    }
    if (!comment.empty())
        create_query->set(create_query->comment, make_intrusive<ASTLiteral>(comment));

    return create_query;
}

void DatabaseDataLake::shutdown()
{
    shutdownStatefulTables();
}

void DatabaseDataLake::shutdownStatefulTables()
{
    std::unordered_map<String, StatefulTable> tables;
    {
        std::lock_guard lock(stateful_tables_mutex);
        tables.swap(stateful_tables);
        stateful_tables_shutting_down += tables.size();
    }
    {
        SCOPE_EXIT(finishStatefulTablesShutdown(tables.size()));
        for (auto & [table_name, table] : tables)
        {
            try
            {
                table.storage->shutdown(/*is_drop*/ false);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to shutdown stateful data lake table " + table_name);
            }
        }
    }

    /// `evictStatefulTable` or another call of this function may still shut down a table that it took from the cache
    /// before, for example a table with the previous settings when `applySettingsChanges` calls this. Wait for it too.
    std::unique_lock lock(stateful_tables_mutex);
    stateful_tables_shut_down.wait(lock, [this]() TSA_REQUIRES(stateful_tables_mutex) { return stateful_tables_shutting_down == 0; });
}

/// Out of line to work around https://github.com/llvm/llvm-project/issues/224802: inlined into `registerDatabaseDataLake`,
/// clang 23 sank a copy into the landing pad of `loadFromQuery`, corrupting the exception in flight. Remove with clang 24.
static NO_INLINE DatabaseDataLakeSettings loadDatabaseDataLakeSettings(const ASTStorage & storage_def, bool is_existing_definition)
{
    DatabaseDataLakeSettings settings;
    if (storage_def.settings)
        settings.loadFromQuery(storage_def, is_existing_definition);
    return settings;
}

void registerDatabaseDataLake(DatabaseFactory & factory);
void registerDatabaseDataLake(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        const auto * database_engine_define = args.create_query.storage;
        const auto & database_engine_name = args.engine_name;

        /// A catalog of databases replicated through a coordination service replays the stored definition as a
        /// `CREATE` query marked with `isRecoveryFromStoredMetadata`. It is an existing definition as well: it was
        /// already validated where it was created, so the validations of a fresh `CREATE` below are skipped for it
        /// just as for `ATTACH`, and an unreachable or unauthorized catalog (for example, a deleted IAM role of an
        /// S3 Tables catalog) must not abort the whole replay and block startup.
        const bool is_recovery_from_stored_metadata = args.context->isRecoveryFromStoredMetadata();
        const bool is_stored_definition = !isFreshDefinition(args.mode) || is_recovery_from_stored_metadata;

        /// `RESTORE DATABASE` replays the definition from a backup as a `CREATE` query. Its settings were accepted when the
        /// database was created, maybe by an older version that accepted more of them, so they are not checked again.
        const DatabaseDataLakeSettings database_settings
            = loadDatabaseDataLakeSettings(*database_engine_define, is_stored_definition || args.is_restore_from_backup);

        std::string_view auth_header_str = database_settings[DatabaseDataLakeSetting::auth_header].value;
        /// Validate `auth_header` on a fresh CREATE only (matches the `allow_experimental_database_*`
        /// gates below, which also self-skip for a stored definition). An already-persisted database whose
        /// `auth_header` was accepted by an older version must still attach at startup, so a
        /// single misconfigured database cannot block the server from starting. The malformed
        /// header is then reported lazily on first use of the database, and a header forbidden by
        /// `http_forbid_headers` is still never sent: `RestCatalog::validateAuthHeaders` rejects it first.
        if (!is_stored_definition && !auth_header_str.empty())
        {
            /// Only headers with a valid `name: value` format are accepted.
            auto pos = auth_header_str.find(':');
            if (pos != std::string::npos)
            {
                DB::HTTPHeaderEntries header_entries{{auth_header_str.substr(0, pos), auth_header_str.substr(pos + 1)}};
                args.context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(header_entries);
            }
            else
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid auth header format. Expected 'HeaderName: HeaderValue'");
            }
        }

        auto catalog_type = database_settings[DB::DatabaseDataLakeSetting::catalog_type].value;
        /// Glue catalog is one per region, so it's fully identified by aws keys and region
        /// There is no URL you need to provide in constructor, even if we would want it
        ///  will be something like https://aws.amazon.com.
        ///
        ///  NOTE: it's still possible to provide endpoint argument for Glue. It's used for fake
        ///  mock glue catalog in tests only.
        bool requires_arguments = catalog_type != DatabaseDataLakeCatalogType::GLUE
            && catalog_type != DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE;

        const ASTFunction * function_define = database_engine_define->engine;

        ASTs engine_args;
        if (requires_arguments && !function_define->arguments)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine `{}` must have arguments", database_engine_name);
        }

        if (function_define->arguments)
        {
            engine_args = function_define->arguments->children;
            if (requires_arguments && engine_args.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine `{}` must have arguments", database_engine_name);
            if (catalog_type == DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE && !engine_args.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Engine `{}` with catalog_type = 'clickhouse' takes no arguments: "
                    "the catalog is this server, so it has no address", database_engine_name);
        }

        if (database_engine_name == "Iceberg"
            && catalog_type != DatabaseDataLakeCatalogType::ICEBERG_REST
            && catalog_type != DatabaseDataLakeCatalogType::S3_TABLES
            && catalog_type != DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE
            && catalog_type != DatabaseDataLakeCatalogType::ICEBERG_ONELAKE
            && catalog_type != DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Engine `Iceberg` must use `rest`, `s3tables`, `biglake`, `onelake`, or `clickhouse` catalog type only");
        }

        for (auto & engine_arg : engine_args)
            engine_arg = evaluateConstantExpressionOrIdentifierAsLiteral(engine_arg, args.context);

        std::string url;
        if (!engine_args.empty())
            url = engine_args[0]->as<ASTLiteral>()->value.safeGet<String>();

        auto engine_for_tables = database_engine_define->clone();
        /// The clone is retained for the lifetime of the database, its SETTINGS may hold credentials, and no reader needs them.
        auto & engine_for_tables_storage = engine_for_tables->as<ASTStorage &>();
        engine_for_tables_storage.reset(engine_for_tables_storage.settings);
        ASTFunction * engine_func = engine_for_tables->as<ASTStorage &>().engine;
        if (engine_func->arguments == nullptr)
        {
            engine_func->arguments = make_intrusive<ASTExpressionList>();
        }

        switch (catalog_type)
        {
            case DatabaseDataLakeCatalogType::ICEBERG_ONELAKE:
            case DatabaseDataLakeCatalogType::ICEBERG_REST:
            case DatabaseDataLakeCatalogType::ICEBERG_BIGLAKE:
            case DatabaseDataLakeCatalogType::ICEBERG_DELTA_SHARING:
            case DatabaseDataLakeCatalogType::ICEBERG_HORIZON:
            case DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE:
            {
                if (!is_stored_definition
                    && !args.context->getSettingsRef()[Setting::allow_database_iceberg])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "DatabaseDataLake with Iceberg Rest catalog is disabled. "
                                    "To allow its usage, enable setting allow_database_iceberg");
                }

                if (!is_stored_definition && catalog_type == DatabaseDataLakeCatalogType::ICEBERG_CLICKHOUSE
                    && !args.context->getServerSettings()[ServerSetting::enable_iceberg_rest_catalog])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "The catalog type `clickhouse` uses the experimental Iceberg REST catalog of this server. "
                                    "To allow its usage, enable the server setting `enable_iceberg_rest_catalog`");
                }

                if (!is_stored_definition && catalog_type == DatabaseDataLakeCatalogType::ICEBERG_HORIZON)
                {
                    const bool has_credential = !database_settings[DatabaseDataLakeSetting::catalog_credential].value.empty();
                    const bool has_auth_header = !database_settings[DatabaseDataLakeSetting::auth_header].value.empty();
                    if (has_credential == has_auth_header)
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Horizon catalog requires exactly one authentication method: "
                            "`catalog_credential` (PAT or key-pair JWT) "
                            "or `auth_header` (Authorization: Bearer <token>)");
                    }

                    /// Horizon scopes are Snowflake session roles, not Polaris principal roles.
                    const auto & scope = database_settings[DatabaseDataLakeSetting::auth_scope].value;
                    if (!has_auth_header && !scope.starts_with("session:role:"))
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Horizon catalog with `catalog_credential` requires `auth_scope` in the form "
                            "`session:role:<ROLE>` (got '{}'). When using a pre-exchanged bearer token via "
                            "`auth_header`, scope is optional",
                            scope);
                    }

                    if (database_settings[DatabaseDataLakeSetting::warehouse].value.empty())
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Horizon catalog requires `warehouse` set to the Snowflake database name "
                            "(usually uppercase, e.g. ICEBERG_TEST_DB)");
                    }
                }

                if (!is_stored_definition && catalog_type == DatabaseDataLakeCatalogType::ICEBERG_ONELAKE)
                {
                    /// Require exactly one auth method: a bearer token, a refresh token (needs a client id,
                    /// a secret only for confidential app registrations), or a client id + secret pair.
                    const bool has_bearer = !database_settings[DatabaseDataLakeSetting::onelake_bearer_token].value.empty();
                    const bool has_refresh = !database_settings[DatabaseDataLakeSetting::onelake_refresh_token].value.empty();
                    const bool has_client_id = !database_settings[DatabaseDataLakeSetting::onelake_client_id].value.empty();
                    const bool has_client_secret = !database_settings[DatabaseDataLakeSetting::onelake_client_secret].value.empty();

                    const auto throw_invalid_auth = []
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "OneLake catalog requires exactly one authentication method: `onelake_bearer_token`, "
                            "or `onelake_refresh_token` with `onelake_client_id` (and `onelake_client_secret` "
                            "for confidential app registrations), or both `onelake_client_id` and `onelake_client_secret`");
                    };

                    if (has_bearer)
                    {
                        if (has_refresh || has_client_id || has_client_secret)
                            throw_invalid_auth();
                    }
                    else if (has_refresh)
                    {
                        if (!has_client_id)
                            throw_invalid_auth();

                        /// The refresh token grant always sends parameters in the request body,
                        /// no matter whether it goes to the default Entra ID token endpoint or to
                        /// a custom `oauth_server_uri`; the query-parameter flavor selected by
                        /// this setting is not implemented for it.
                        if (!database_settings[DatabaseDataLakeSetting::oauth_server_use_request_body].value)
                            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "`oauth_server_use_request_body = 0` is not supported together with `onelake_refresh_token`: "
                                "the refresh token grant always sends parameters in the request body, "
                                "regardless of `oauth_server_uri`");

                        /// In refresh-token mode the storage layer reuses the catalog access token,
                        /// so a scope accepted by the catalog but not by Azure storage would pass
                        /// CREATE and then fail on the first table read.
                        if (database_settings[DatabaseDataLakeSetting::auth_scope].changed
                            && database_settings[DatabaseDataLakeSetting::auth_scope].value != ONELAKE_STORAGE_AUTH_SCOPE)
                            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "`onelake_refresh_token` requires `auth_scope` to be the Azure storage audience '{}' "
                                "(or unset), because the same access token is used for both the catalog and Azure "
                                "storage requests. Got `auth_scope` = '{}'",
                                ONELAKE_STORAGE_AUTH_SCOPE,
                                database_settings[DatabaseDataLakeSetting::auth_scope].value);
                    }
                    else if (!has_client_id || !has_client_secret)
                        throw_invalid_auth();
                }

                break;
            }
            case DatabaseDataLakeCatalogType::GLUE:
            {
                if (!is_stored_definition
                    && !args.context->getSettingsRef()[Setting::allow_database_glue_catalog])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "DatabaseDataLake with Glue catalog is disabled. "
                                    "To allow its usage, enable setting allow_database_glue_catalog");
                }

                break;
            }
            case DatabaseDataLakeCatalogType::UNITY:
            {
                if (!is_stored_definition
                    && !args.context->getSettingsRef()[Setting::allow_database_unity_catalog])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "DataLake database with Unity catalog catalog is disabled. "
                                    "To allow its usage, enable setting allow_database_unity_catalog");
                }

                break;
            }
            case DatabaseDataLakeCatalogType::ICEBERG_HIVE:
            {
                if (!is_stored_definition
                    && !args.context->getSettingsRef()[Setting::enable_database_hms_catalog])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "DatabaseDataLake with Iceberg Hive catalog is experimental. "
                                    "To allow its usage, enable setting enable_database_hms_catalog");
                }

                break;
            }
            case DatabaseDataLakeCatalogType::PAIMON_REST:
            {
                if (!is_stored_definition
                    && !args.context->getSettingsRef()[Setting::enable_database_paimon_rest_catalog])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "DatabaseDataLake with Paimon Rest catalog is experimental. "
                                    "To allow its usage, enable setting enable_database_paimon_rest_catalog");
                }

                break;
            }
            case DatabaseDataLakeCatalogType::S3_TABLES:
            {
                if (!is_stored_definition
                    && !args.context->getSettingsRef()[Setting::allow_database_iceberg])
                {
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                    "DatabaseDataLake with S3 Tables catalog (Iceberg REST) is disabled. "
                                    "To allow its usage, enable setting allow_database_iceberg");
                }

                break;
            }
            case DatabaseDataLakeCatalogType::NONE:
                break;
        }

        /// The catalog client is cached for every later query, so capture the restriction now from the CREATE
        /// query rather than relying on the live per-session setting.
        const bool allow_server_credentials_in_user_queries
            = args.context->getSettingsRef()[Setting::s3_allow_server_credentials_in_user_queries];

        /// A database is replayed from its stored `ATTACH DATABASE` statement with plain `ATTACH` on startup
        /// (unlike tables, which use `FORCE_ATTACH`), so `isLoadingFromExistingMetadata` is too narrow. Treat the
        /// loader's attach (server startup) as a metadata load so a now-restricted catalog is left unavailable
        /// instead of aborting startup. The loader flag, not `internal`, is the discriminator: wrappers such as
        /// `PARALLEL WITH` run user statements as internal ones, and a user `ATTACH DATABASE` stays fail-closed.
        /// A replay of a stored definition as `CREATE` (see `is_recovery_from_stored_metadata` above) counts as well.
        const bool is_loading_from_existing_metadata
            = (args.is_metadata_replay && expectsExistingState(args.mode)) || is_recovery_from_stored_metadata;

        return std::make_shared<DatabaseDataLake>(
            args.database_name,
            url,
            database_settings,
            database_engine_define->clone(),
            std::move(engine_for_tables),
            args.uuid,
            allow_server_credentials_in_user_queries,
            is_loading_from_existing_metadata,
            /// A user `CREATE DATABASE` and a full-definition `ATTACH DATABASE ... ENGINE = ...` supply a fresh
            /// table engine definition; server startup, a short `ATTACH DATABASE db`, `RESTORE DATABASE` and a replay
            /// marked with `isRecoveryFromStoredMetadata` replay an accepted one. `args.internal` is not used here: it
            /// is also set for user statements run by `PARALLEL WITH` or `EXECUTE AS`.
            /*table_definition_mode=*/(args.create_query.attach_short_syntax || args.is_metadata_replay || args.is_restore_from_backup
                                       || is_recovery_from_stored_metadata)
                ? LoadingStrictnessLevel::ATTACH
                : LoadingStrictnessLevel::CREATE,
            !is_stored_definition,
            /// Keyed on the mode and the restore and recovery flags, not `internal`: a user `CREATE` wrapped in
            /// `PARALLEL WITH` or `EXECUTE AS` runs as an internal query and must still build the catalog eagerly.
            /// A replica replaying a restored definition runs as `SECONDARY_CREATE`, hence the restore flag.
            /*defer_catalog_initialization=*/defersExternalConnections(args.mode) || args.is_restore_from_backup
                || is_recovery_from_stored_metadata);
    };
    /// TODO: DataLakeCatalog is polymorphic — underlying source (S3, Azure, HDFS, etc.) depends
    /// on the catalog type chosen at runtime. Consider adding source_access_type once a mechanism
    /// for runtime-dependent or composite source checks exist.
    /// datalake catalog should support different storage types,
    /// we need a function to check if the url is S3 or Azure.
    /// right now we assume it's a S3 url
    auto secret_arguments = s3DatabaseSecretArguments();
    secret_arguments.secret_settings = DataLake::settingsToHide();
    factory.registerDatabase("DataLakeCatalog", create_fn, std::move(secret_arguments), {
        .supports_arguments = true,
        .supports_settings = true,
        .is_external = true,
        .has_builtin_setting_fn = DatabaseDataLakeSettings::hasBuiltin,
    }, Documentation{
        .description = R"DOCS_MD(
The `DataLakeCatalog` database engine enables you to connect ClickHouse to external
data catalogs and query open table format data without the need for data duplication.
This transforms ClickHouse into a powerful query engine that works seamlessly with
your existing data lake infrastructure.

## Supported catalogs {#supported-catalogs}

The `DataLakeCatalog` engine supports the following data catalogs:

- **AWS Glue Catalog** - For Iceberg tables in AWS environments
- **Databricks Unity Catalog** - For Delta Lake and Iceberg tables
- **Hive Metastore** - Traditional Hadoop ecosystem catalog
- **REST Catalogs** - Any catalog supporting the Iceberg REST specification

## Creating a database {#creating-a-database}

Iceberg, Unity, and Glue catalogs are enabled by default. The Hive Metastore and Paimon REST catalogs are experimental:

```sql
SET enable_database_hms_catalog = 1;
SET enable_database_paimon_rest_catalog = 1;
```

Databases with the `DataLakeCatalog` engine can be created using the following syntax:

```sql
CREATE DATABASE database_name
ENGINE = DataLakeCatalog(catalog_endpoint[, user, password])
SETTINGS
catalog_type,
[...]
```

The following settings are supported:

| Setting                 | Description                                                                             |
|-------------------------|-----------------------------------------------------------------------------------------|
| `catalog_type`          | Type of catalog: `glue`, `unity` (Delta, or Delta and Iceberg with `use_unity_catalog_v2`), `rest` (Iceberg), `hive`, `onelake` (Iceberg), `delta_sharing` (Iceberg, flat namespaces), `horizon` (Snowflake Horizon Iceberg REST) |
| `warehouse`             | The warehouse/database name to use in the catalog.                                      |
| `catalog_credential`    | Authentication credential for the catalog (e.g., API key or token)                      |
| `use_unity_catalog_v2`  | For `catalog_type = 'unity'`: use the new implementation, which serves both Delta Lake and Iceberg tables. Default: `true`. Set it on `CREATE`, or change it for an existing database with `ALTER DATABASE ... MODIFY SETTING`. |
| `auth_header`           | Custom HTTP header for authentication with the catalog service                          |
| `auth_scope`            | OAuth2 scope for authentication (if using OAuth)                                        |
| `storage_endpoint`      | Endpoint URL for the underlying storage. If it is not set, an S3 table uses the endpoint that the catalog vends with the table (with `vended_credentials`), or else the `s3.endpoint` from the `overrides` or `defaults` of the Iceberg REST catalog configuration. |
| `oauth_server_uri`      | URI of the OAuth2 authorization server for authentication                               |
| `vended_credentials`    | Boolean indicating whether to use vended credentials from the catalog (supports AWS S3 and Azure ADLS Gen2) |
| `aws_access_key_id`     | AWS access key ID for S3/Glue access (if not using vended credentials)                  |
| `aws_secret_access_key` | AWS secret access key for S3/Glue access (if not using vended credentials)              |
| `aws_role_arn`          | ARN of the IAM role to assume for AWS/Glue access. When set, ClickHouse uses AWS STS `AssumeRole` with base credentials from `aws_access_key_id` and `aws_secret_access_key` when both are provided, or from the default AWS credential chain otherwise (the role must trust the identity the server runs under). |
| `aws_role_session_name` | Session name used for the AWS STS `AssumeRole` call. Optional; defaults to `ClickHouseSession`. |
| `aws_external_id`       | External ID passed to AWS STS `AssumeRole`, matching the `sts:ExternalId` condition on the role's trust policy. Use this when the role is owned by a third party, such as ClickHouse Cloud. |
| `region`                | AWS region for the service (e.g., `us-east-1`)                                          |
| `dlf_access_key_id`     | Access key ID for DLF access                                                            |
| `dlf_access_key_secret` | Access key Secret for DLF access                                                        |
| `force_add_bucket`      | When constructing object-storage URLs from the catalog-provided table location and `storage_endpoint`, prepend the bucket/container name even if the endpoint already contains it. Default: `false`. Set to `true` for catalogs that hand back paths without the bucket and require it to be added at the URL-construction step (Polaris-style paths). |
| `snapshot_loading_mode` | For Iceberg REST based catalogs: the `snapshots` query parameter of the load-table request. `all` loads every snapshot of the table, `refs` loads only the snapshots referenced by branches and tags. `auto` (the default) uses the `snapshot-loading-mode` that the catalog advertises in its configuration, or `all` if it advertises none. A `snapshot-loading-mode` in the catalog's `overrides` is used even when the setting is set. ClickHouse reads snapshots from the table's metadata file, so `refs` only makes the catalog response smaller, which matters for tables with a long snapshot history. Requires catalog support: some catalogs reject `refs` for tables with statistics files, or omit `metadata-location` from the response. |

## Table settings {#table-settings}

The catalog does not store ClickHouse settings, so they cannot be set for one table, except `iceberg_format_version` in `CREATE TABLE`.
Some settings of the [Iceberg table engine](/engines/table-engines/integrations/iceberg) can be set for the database instead,
which applies them to all its Iceberg tables. `ALTER DATABASE ... MODIFY SETTING` changes them for any catalog type:

| Setting                 | Description                                                                             |
|-------------------------|-----------------------------------------------------------------------------------------|
| `iceberg_timezone_for_timestamptz` | The time zone of the `DateTime64` type that Iceberg `timestamptz` and `timestamptz_ns` columns of the tables in the database are mapped to. Default: `UTC`. |
| `iceberg_format_version` | The format version of the new tables, unless `CREATE TABLE` sets it. Default: `2`. |
| `allow_iceberg_compaction`, `enable_cleanup_old_data_files_compaction`, `iceberg_compaction_lock_lease_seconds`, `iceberg_compaction_delay_bias`, `iceberg_compaction_data_cleanup`, `iceberg_read_with_snapshot_lease`, `iceberg_snapshot_lease_seconds`, `iceberg_outdated_snapshot_lifetime_seconds`, `iceberg_max_number_datafiles_to_compact`, `iceberg_data_file_size_lower_threshold_compaction`, `iceberg_compaction_max_bytes_to_merge`, `iceberg_compaction_max_rows_to_merge` | The background compaction of the tables and the cleanup after it, the same as for an Iceberg table. Changing them stops the background compaction of the tables, and the next query to a table starts it again with the new values. |

The other settings of the Iceberg and Paimon table engines cannot be set for the database, except `disk` and the format
settings: they tell where the metadata file of a table is, which the catalog tells instead, configure a catalog of the table
itself, or make sense only for one table, such as `paimon_keeper_path`.

## Referencing tables in namespaces {#referencing-tables-in-namespaces}

<Note>
Namespace-aware name resolution is an experimental feature, disabled by default. Enable it
with `SET enable_table_namespaces = 1`. A dotted path such as
`catalog_name.namespace.table` is shorthand for the quoted form
`` catalog_name.`namespace.table` `` and needs the setting in a query that reads from it; without the
setting such a query is rejected and the quoted form has to be used. Statements that name their target
table (`INSERT`, `CREATE`, `DROP`, `ALTER`, `DESCRIBE` and similar) accept the path regardless of the
setting. A stored definition, such as the query of a view or a materialized view, is checked like a
query each time it is analysed, starting with the `CREATE` statement; see below.
</Note>

Data lake catalogs organize tables into namespaces, which can be nested to
several levels. A table's fully-qualified name inside the catalog is therefore
`namespace.table` (or `namespace1.namespace2.table` for a nested namespace),
and it can always be referenced by quoting that name as a single identifier:

```sql
SELECT * FROM catalog_name.`namespace.table`;
```

You can also spell out every part with dots:

- `db.ns.table` (three or more parts) in a table expression requires `enable_table_namespaces`
  and is read as the table path `ns.table` inside database `db`; it is then
  subject to the same two-part rule as `a.b` below, with `a` = `db`.
- With `enable_table_namespaces` enabled, a two-part name `a.b` in a
  table expression is resolved as table `b` of database `a`, and also as table
  `a.b` of the current database if that database supports table namespaces
  (a data lake catalog) and `a` is not `system`. A catalog namespace named
  `system` is referenced as `` `system.t` `` or `catalog_name.system.t`.
  Database `a` must exist; when only one of the two tables exists it is used,
  and when both exist and the user can access both, the query fails with
  `AMBIGUOUS_IDENTIFIER`; if the user can access only one, that one is used. Other
  statements (`EXISTS`, `DESCRIBE`, `INSERT`, `SHOW CREATE TABLE`, DDL)
  always read `a.b` as database `a`, table `b`.
- SQL stored in definitions (view and materialized view bodies, row policy
  conditions, mutations, column `DEFAULT` / `MATERIALIZED` / `ALIAS`
  expressions, `ClickHouse` dictionary source queries executed on the same
  server, SQL function bodies, the input queries of an `Executable` or
  `ExecutablePool` table, the query argument of the table function when a table
  created with `CREATE TABLE ... AS f(...)` is read) always reads `a.b` as
  database `a`, table `b`; the query argument of table functions `view`,
  `viewIfPermitted`, `eval`, `obfuscate`, `explain` and `executable` that such
  SQL calls keeps the two-part rule. In a stored definition, reference a catalog table as
  ``catalog_name.`ns.t` ``. The path form `catalog_name.ns.t` needs
  `enable_table_namespaces` each time the definition is analysed, with the settings in
  effect there: those of the user who creates the view, reads it, or inserts into the source table
  of a materialized view. A table `TTL` is analysed with the server settings, and a refreshable
  materialized view is not refreshed with the settings of the session that created it, so a session
  setting does not apply to them. To make a definition independent of these settings, use the quoted
  name or add `SETTINGS enable_table_namespaces = 1` to the query inside it; the clause
  is ignored for a user with `readonly = 1`, the quoted name works for everyone. A definition is
  written to disk with the quoted name, so after a restart or `ATTACH` a path in a table expression
  of it no longer needs the setting, while a path as the right operand of `IN`
  (`x IN catalog_name.ns.t`) and as a column qualifier (`catalog_name.ns.t.x`) is stored as written
  and still needs it. A dictionary `QUERY` is kept as text, runs in the dictionary's own context and needs the
  setting in the query's own `SETTINGS` clause. In view bodies and column expressions, `` `ns.t` ``
  also works when the catalog is the current database at creation: it is qualified
  then and stored as ``catalog_name.`ns.t` ``.

```sql
-- Equivalent to catalog_name.`namespace.table`
SELECT * FROM catalog_name.namespace.table;

-- Equivalent to catalog_name.`namespace1.namespace2.table`
SELECT * FROM catalog_name.namespace1.namespace2.table;
```

The path form is accepted by every statement that parses a table name with the
common table-name grammar: `SELECT`, `INSERT`, `CREATE TABLE`, `DROP TABLE`,
`ALTER TABLE`, `RENAME TABLE`, `OPTIMIZE TABLE`, `CHECK TABLE`, `SYSTEM` commands,
`EXISTS TABLE`, `DESCRIBE`, `SHOW CREATE TABLE`, `SHOW COLUMNS` and `SHOW INDEXES`.
It is not accepted in `BACKUP` / `RESTORE` table lists, in access-control statements
(`GRANT`, row and masking policies) or as the table argument of the `remote` table
function; use the quoted form there. With the setting enabled, a column qualifier may
spell the table path the same way: `SELECT namespace.table.column FROM catalog_name.namespace.table`.

A back-quoted component containing a dot spells the same path as the separate
parts, exactly as for column names: `` catalog_name.`a.b`.table ``,
`catalog_name.a.b.table` and `` catalog_name.`a.b.table` `` denote the same
table. Catalog objects whose native names contain literal dots cannot be told
apart from nested paths, because the catalogs themselves spell nested namespaces
with dots.

## Iceberg views {#iceberg-views}

With `catalog_type = 'rest'`, the database also shows the [Iceberg views](https://iceberg.apache.org/view-spec/) of the catalog,
read-only. A view is listed by `SHOW TABLES` and in `system.tables` with the engine `View`, `DESCRIBE` shows the columns of its
schema, and `SHOW CREATE TABLE` shows its SQL. A catalog whose configuration lists its endpoints without the view endpoints has no views.

A view can store its SQL in several dialects. A query of the view runs the SQL in the first dialect it has among those that the
setting [iceberg_view_dialects](/reference/settings/session-settings/iceberg#iceberg_view_dialects) allows, `clickhouse` by default. The SQL is
run as ClickHouse SQL whatever its dialect, without translation, so allow a dialect such as `spark` or `trino` only for views whose SQL
is also valid ClickHouse SQL. A query of a view without SQL in an allowed dialect throws an exception that names the dialects it has.

The tables that the SQL reads are tables of the same database:

- a table name without a namespace, `t`, is the table `t` of the default namespace of the view;
- a table name with a namespace, `ns.t`, is the table `t` of the namespace `ns`. A table name with more parts, such as `catalog.ns.t`, is not supported.

The SQL cannot use table functions. Its result is matched to the schema of the view by position: each column is renamed to the
column of the schema and cast to its type, and a query of the view throws an exception if the number of columns differs.
A view can read other views, up to the depth set by [max_iceberg_view_depth](/reference/settings/session-settings/max#max_iceberg_view_depth);
a view that refers to itself throws an exception when it is queried.

```sql
SHOW TABLES FROM database_name;
DESCRIBE TABLE database_name.`namespace_name.view_name`;
SELECT * FROM database_name.`namespace_name.view_name` SETTINGS iceberg_view_dialects = 'clickhouse, spark';
```

## Examples {#examples}

See below sections for examples of using the `DataLakeCatalog` engine:

* [Unity Catalog](/guides/use-cases/data-warehousing/unity-catalog)
* Unity Catalog with Delta Lake and Iceberg tables
    With `use_unity_catalog_v2 = 1`, the `unity` catalog serves both Delta Lake and Iceberg tables,
    detecting the format of each table.
```sql
CREATE DATABASE database_name
ENGINE = DataLakeCatalog('https://<workspace>.cloud.databricks.com/api/2.1/unity-catalog')
SETTINGS
    catalog_type = 'unity',
    use_unity_catalog_v2 = 1,
    warehouse = 'my_catalog',
    catalog_credential = '<client_id>:<client_secret>';
SHOW TABLES FROM database_name;
SELECT count() FROM database_name.`schema_name.table_name`;
```
    `catalog_credential` accepts an OAuth service principal as `<client_id>:<client_secret>`,
    a personal access token (`dapi...`), or a pre-obtained OAuth token.
* [Glue Catalog](/guides/use-cases/data-warehousing/glue-catalog)
* OneLake Catalog
```sql
CREATE DATABASE database_name
ENGINE = DataLakeCatalog(catalog_endpoint)
SETTINGS
    catalog_type = 'onelake',
    warehouse = warehouse,
    onelake_tenant_id = tenant_id,
    oauth_server_uri = server_uri,
    auth_scope = auth_scope,
    onelake_client_id = client_id,
    onelake_client_secret = client_secret;
SHOW TABLES IN database_name;
SELECT count() from database_name.table_name;
```
    To authenticate without sharing a client secret, set `onelake_bearer_token` to a pre-obtained
    bearer token (scoped to https://storage.azure.com) instead of
    `onelake_client_id`/`onelake_client_secret`. ClickHouse does not refresh the token, so the
    database must be recreated after it expires.
)DOCS_MD",
        .syntax = "ENGINE = DataLakeCatalog('catalog_url'[, 'user', 'password']) SETTINGS catalog_type = '...'",
        .related = {}});
}

}

#endif
