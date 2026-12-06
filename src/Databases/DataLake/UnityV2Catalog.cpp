#include <Databases/DataLake/UnityV2Catalog.h>

#if USE_AVRO && USE_PARQUET

#include <Databases/DataLake/RestCatalog.h>
#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/UnityCatalogUtils.h>
#include <IO/HTTPCommon.h>
#include <Common/SettingsChanges.h>
#include <DataTypes/DataTypeNullable.h>
#include <Poco/URI.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <IO/Operators.h>
#include <IO/WriteHelpers.h>
#include <IO/parseURI.h>
#include <sstream>
#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaSchemaJSON.h>
#include <Interpreters/Context.h>
#include <Common/HTTPHeaderFilter.h>
#include <fmt/ranges.h>

namespace DB::ErrorCodes
{
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
}

namespace DB::DatabaseDataLakeSetting
{
    extern const DatabaseDataLakeSettingsBool use_unity_catalog_v2;
}

namespace
{

/// `ALTER DATABASE ... MODIFY SETTING` on a Unity catalog may only switch the implementation.
[[maybe_unused]] const bool unity_settings_alter_validator_registered = []
{
    DataLake::CatalogSettingsAlterValidatorFactory::instance().registerValidator(
        DB::DatabaseDataLakeCatalogType::UNITY,
        [](const DB::DatabaseDataLakeSettings &, const DB::SettingsChanges & changes)
        {
            const auto & alterable_setting
                = DB::DatabaseDataLakeSettings::getSettingName(DB::DatabaseDataLakeSetting::use_unity_catalog_v2);
            for (const auto & change : changes)
            {
                if (change.name != alterable_setting)
                    throw DB::Exception(
                        DB::ErrorCodes::BAD_ARGUMENTS,
                        "Setting `{}` cannot be altered for a Unity catalog (alterable settings are: {})",
                        change.name,
                        alterable_setting);
            }
        });
    return true;
}();

}

namespace DataLake
{

static const auto SCHEMAS_ENDPOINT = "schemas";
static const auto TABLES_ENDPOINT = "tables";
static const auto TEMPORARY_CREDENTIALS_ENDPOINT = "temporary-table-credentials";

/// Formats handled by the Delta reader. UniForm (`DELTA_UNIFORM_ICEBERG`) can be read as either
/// Delta or Iceberg, and we choose to read it as Delta because the Delta log is the source of truth.
[[clang::no_destroy]] static const std::unordered_set<std::string> DELTA_READER_FORMATS = {"DELTA", "DELTA_UNIFORM_ICEBERG"};
/// Formats handled by the Iceberg reader (via the Iceberg REST catalog endpoint).
[[clang::no_destroy]] static const std::unordered_set<std::string> ICEBERG_READER_FORMATS = {"ICEBERG"};

/// Other table types (views, foreign tables, shallow clones) do not support direct reads of their storage.
/// A streaming table or a materialized view is readable in its managed form, see `READ_AS_MANAGED_PARAMS`.
[[clang::no_destroy]] static const std::unordered_set<std::string> READABLE_TABLE_TYPES = {"MANAGED", "EXTERNAL"};

/// Databricks reports managed Iceberg tables with `data_source_format` == `DELTA`,
/// so only `securable_kind` tells them apart from plain Delta tables.
[[clang::no_destroy]] static const std::unordered_set<std::string> ICEBERG_SECURABLE_KINDS = {
    "TABLE_DELTA_ICEBERG_MANAGED",
    "TABLE_DELTA_ICEBERG_EXTERNAL",
};

static bool hasIcebergSecurableKind(const Poco::JSON::Object::Ptr & table_json)
{
    return hasValueAndItsNotNone("securable_kind", table_json)
        && ICEBERG_SECURABLE_KINDS.contains(table_json->get("securable_kind").extract<String>());
}

/// Backwards compatibility with the Delta-only Unity catalog, which accepted a table by
/// `securable_kind` alone. Delta tables are documented to always carry `data_source_format`,
/// so this likely never fires, but it keeps the shipped acceptance rule for records without the format.
static bool hasCompatDeltaSecurableKind(const Poco::JSON::Object::Ptr & table_json)
{
    return hasValueAndItsNotNone("securable_kind", table_json)
        && UNITY_DELTA_SECURABLE_KINDS.contains(table_json->get("securable_kind").extract<String>());
}

/// An absent `table_type` does not reject the table; the format checks handle that case.
static bool hasReadableTableType(const Poco::JSON::Object::Ptr & table_json)
{
    if (!hasValueAndItsNotNone("table_type", table_json)
        || READABLE_TABLE_TYPES.contains(table_json->get("table_type").extract<String>()))
        return true;

    /// Backwards compatibility with the Delta-only Unity catalog, which reads a Delta table with any `table_type`.
    return isUnityDeltaTable(table_json);
}

struct UnityV2CatalogFullSchemaName
{
    std::string catalog_name;
    std::string schema_name;
};

static UnityV2CatalogFullSchemaName parseFullSchemaName(const std::string & full_name)
{
    auto first_dot = full_name.find('.');
    auto catalog_name = full_name.substr(0, first_dot);
    auto schema = full_name.substr(first_dot + 1);
    return UnityV2CatalogFullSchemaName{.catalog_name = catalog_name, .schema_name = schema};
}

UnityV2Catalog::UnityV2Catalog(
    const std::string & catalog_,
    const std::string & base_url_,
    std::string_view catalog_credential_,
    const std::string & auth_scope_,
    std::string_view auth_header_,
    const std::string & oauth_server_uri_,
    DB::ContextPtr context_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : ICatalog(catalog_)
    , DB::WithContext(context_)
    , base_url_str(base_url_)
    , base_url(base_url_)
    , log(getLogger("UnityV2Catalog(" + catalog_ + ")"))
    , auth_scope(auth_scope_)
    , oauth_server_uri(oauth_server_uri_)
    , snapshot_loading_mode(snapshot_loading_mode_)
{
    maybeSetAuthHeader(catalog_credential_, auth_header_);
    if (auth_header)
        return;

    auto colon_pos = catalog_credential_.find(':');
    if (colon_pos != std::string::npos)
    {
        use_oauth = true;
        client_id = catalog_credential_.substr(0, colon_pos);
        client_secret = catalog_credential_.substr(colon_pos + 1);
    }
    else
    {
        use_oauth = false;
        access_token = AccessToken{.token = DB::SecretString(catalog_credential_), .expires_at = std::nullopt};
    }
}

UnityV2Catalog::~UnityV2Catalog() = default;

void UnityV2Catalog::maybeSetAuthHeader(std::string_view catalog_credential_, std::string_view auth_header_)
{
    if (!catalog_credential_.empty() || auth_header_.empty())
        return;

    auth_header = parseAuthHeader(auth_header_);
    /// CREATE checks `http_forbid_headers`, ATTACH does not.
    DB::HTTPHeaderEntries header_to_check{*auth_header};
    getContext()->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(header_to_check);
}

std::string UnityV2Catalog::getOAuthRequestParams() const
{
    String encoded_auth_scope;
    String encoded_client_id;
    String encoded_client_secret;
    Poco::URI::encode(auth_scope, auth_scope, encoded_auth_scope);
    Poco::URI::encode(client_id, client_id, encoded_client_id);
    Poco::URI::encode(client_secret, client_secret, encoded_client_secret);

    return fmt::format(
        "grant_type=client_credentials&scope={}&client_id={}&client_secret={}",
        encoded_auth_scope, encoded_client_id, encoded_client_secret);
}

AccessToken UnityV2Catalog::retrieveAccessToken() const
{
    Poco::URI url;
    if (oauth_server_uri.empty())
    {
        url = DB::parseURI(base_url_str);
        url.setPathEtc("/oidc/v1/token");
    }
    else
        url = DB::parseURI(oauth_server_uri);

    return requestOAuthToken(getContext(), url, getOAuthRequestParams());
}

void UnityV2Catalog::ensureBearerToken(bool force_refresh) const
{
    if (access_token.has_value())
    {
        if (!use_oauth || (!force_refresh && !access_token->isExpired()))
            return;

        LOG_DEBUG(log, "Refreshing bearer token via OAuth ({})", force_refresh ? "rejected by the catalog" : "expired");
        access_token.reset();
        /// `iceberg_rest_catalog` keeps the bearer token inside its auth header, so it must be recreated with the new token.
        iceberg_rest_catalog.reset();
    }

    if (!use_oauth)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "No bearer token and not using OAuth");

    access_token = retrieveAccessToken();
}

DB::SecretString UnityV2Catalog::getBearerToken(bool force_refresh) const
{
    std::lock_guard lock(token_mutex);
    ensureBearerToken(force_refresh);
    return access_token->token;
}

DB::HTTPHeaderEntries UnityV2Catalog::getAuthHeaders(bool force_refresh) const
{
    if (auth_header)
        return {*auth_header};

    auto token = getBearerToken(force_refresh);
    /// Empty token: anonymous deployment.
    if (token.empty())
        return {};

    DB::HTTPHeaderEntries headers{{"Authorization", fmt::format("Bearer {}", token)}};
    getContext()->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(headers);
    return headers;
}

template <typename Func>
auto UnityV2Catalog::requestWithRetry(Func && make_request) const
{
    return requestWithTokenRefresh(/* enable_refresh = */ use_oauth, std::forward<Func>(make_request));
}

std::pair<Poco::Dynamic::Var, std::string> UnityV2Catalog::getJSONRequest(
    const std::string & route,
    const Poco::URI::QueryParameters & params) const
{
    return requestWithRetry([&](bool force_refresh)
    {
        return makeHTTPRequestAndReadJSON(
            base_url / route, getContext(), /* bearer_token = */ "", params, getAuthHeaders(force_refresh));
    });
}

std::pair<Poco::JSON::Object::Ptr, std::string> UnityV2Catalog::tryGetStreamingTableOrMaterializedViewAsManaged(const std::string & full_table_name) const
{
    try
    {
        /// A second GET for the same table, now with `READ_AS_MANAGED_PARAMS`.
        auto json = getJSONRequest(std::filesystem::path{TABLES_ENDPOINT} / full_table_name, READ_AS_MANAGED_PARAMS).first;
        return {json.extract<Poco::JSON::Object::Ptr>(), ""};
    }
    catch (const DB::HTTPException & e)
    {
        /// Databricks answers 400 when the table cannot be read as a managed table.
        if (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST)
        {
            LOG_DEBUG(log, "Unity does not expose table {} as a managed table: {}", full_table_name, e.message());
            return {nullptr, e.message()};
        }

        throw;
    }
}

std::pair<Poco::Dynamic::Var, std::string> UnityV2Catalog::postJSONRequest(
    const std::string & route,
    std::function<void(DB::WriteBuffer &)> out_stream_callback) const
{
    /// `out_stream_callback` is copied, not moved: the retry has to send the same body again.
    return requestWithRetry([&](bool force_refresh)
    {
        auto headers = getAuthHeaders(force_refresh);
        /// Some Unity servers answer HTTP 500 to a POST without an explicit `Content-Type`.
        headers.emplace_back("Content-Type", "application/json");
        return makeHTTPRequestAndReadJSON(
            base_url / route, getContext(), /* bearer_token = */ "", {}, headers,
            Poco::Net::HTTPRequest::HTTP_POST, out_stream_callback);
    });
}

void UnityV2Catalog::deleteRequest(const std::string & route) const
{
    requestWithRetry([&](bool force_refresh)
    {
        auto buf = createReadBuffer(
            base_url / route, getContext(), /* bearer_token = */ "", {}, getAuthHeaders(force_refresh),
            Poco::Net::HTTPRequest::HTTP_DELETE);
        /// The response body carries no useful data.
        buf->ignoreAll();
    });
}

DataLakeTableFormat UnityV2Catalog::detectTableFormat(const Poco::JSON::Object::Ptr & table_json) const
{
    /// Checked before the format, because managed Iceberg tables report `data_source_format` == `DELTA`.
    if (hasIcebergSecurableKind(table_json))
        return DataLakeTableFormat::ICEBERG;

    if (!hasValueAndItsNotNone("data_source_format", table_json))
    {
        if (hasCompatDeltaSecurableKind(table_json))
            return DataLakeTableFormat::DELTA;

        LOG_DEBUG(log, "Table JSON has no data_source_format");
        return DataLakeTableFormat::UNKNOWN;
    }

    auto format = table_json->get("data_source_format").extract<String>();
    if (DELTA_READER_FORMATS.contains(format))
        return DataLakeTableFormat::DELTA;
    if (ICEBERG_READER_FORMATS.contains(format))
        return DataLakeTableFormat::ICEBERG;

    LOG_DEBUG(log, "Unrecognized data_source_format: '{}'", format);
    return DataLakeTableFormat::UNKNOWN;
}

bool UnityV2Catalog::empty() const
{
    auto all_schemas = getSchemas("");
    for (const auto & schema : all_schemas)
    {
        if (!getTablesForSchemaIfExists(schema, 1).empty())
            return false;
    }
    return true;
}

CatalogTables UnityV2Catalog::getTables() const
{
    CatalogTables result;
    auto all_schemas = getSchemas("");
    for (const auto & schema : all_schemas)
    {
        auto schema_tables = getTablesForSchemaIfExists(schema);
        result.insert(result.end(), schema_tables.begin(), schema_tables.end());
    }
    return result;
}

DataLake::ICatalog::Namespaces UnityV2Catalog::getNamespaces() const
{
    /// Unity schemas are flat — they cannot contain nested namespaces.
    return getSchemas("");
}

CatalogTables UnityV2Catalog::listTablesInNamespaceDirect(const std::string & namespace_name) const
{
    return getTablesForSchemaIfExists(namespace_name);
}

bool UnityV2Catalog::existsTable(const std::string & schema_name, const std::string & table_name) const
{
    auto full_table_name = fmt::format("{}.{}.{}", warehouse, schema_name, table_name);
    try
    {
        auto json = getJSONRequest(std::filesystem::path{TABLES_ENDPOINT} / full_table_name).first;
        const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();
        return hasValueAndItsNotNone("name", object)
            && object->get("name").extract<String>() == table_name;
    }
    catch (const DB::HTTPException & e)
    {
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            throw;

        /// The OSS server also maps a missing catalog or schema to 404, so probe the schema
        /// to keep a misconfigured namespace an error instead of an absent table.
        checkNamespaceExists(schema_name);
        LOG_DEBUG(log, "Unity table {} does not exist", full_table_name);
        return false;
    }
}

bool UnityV2Catalog::schemaExists(const std::string & schema_name) const
{
    try
    {
        (void)getJSONRequest(std::filesystem::path{SCHEMAS_ENDPOINT} / fmt::format("{}.{}", warehouse, schema_name));
        return true;
    }
    catch (const DB::HTTPException & e)
    {
        if (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            return false;
        throw;
    }
}

void UnityV2Catalog::checkNamespaceExists(const std::string & schema_name) const
{
    if (!schemaExists(schema_name))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "DeltaLake catalog `{}` has no schema `{}` (or the catalog itself does not exist)",
            warehouse, schema_name);
}

CatalogTables UnityV2Catalog::getTablesForSchemaIfExists(const std::string & schema, size_t limit) const
{
    try
    {
        return getTablesForSchema(schema, limit);
    }
    catch (const DB::HTTPException & e)
    {
        /// Another client may drop a schema between it being listed and its tables being listed, and
        /// in a shared catalog that must not fail the whole `SHOW TABLES` / `system.tables`. A 404 does
        /// not say what is missing (see `existsTable`), so probe the schema: if it is still there, the
        /// 404 means something else and keeps propagating.
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_NOT_FOUND || schemaExists(schema))
            throw;

        LOG_DEBUG(log, "Unity schema {}.{} disappeared while listing its tables: {}", warehouse, schema, e.displayText());
        return {};
    }
}

void UnityV2Catalog::createTable(
    const String & namespace_name,
    const String & table_name,
    const String & table_location,
    Poco::JSON::Object::Ptr metadata_content) const
{
    /// Iceberg metadata carries `schemas`, Delta metadata carries `fields`.
    if (!metadata_content->has("fields"))
    {
        /// Registers an external table at the location where `v1.metadata.json` was already written, like the Delta branch below.
        requestWithRetry([&](bool force_refresh)
        {
            getIcebergRestCatalog(force_refresh)->createTable(namespace_name, table_name, table_location, metadata_content);
        });
        return;
    }

    auto fields = metadata_content->getArray("fields");
    if (!fields)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Delta schema fields are missing for Unity createTable");

    auto body = buildUnityCreateTableBody(
        warehouse, namespace_name, table_name, table_location, buildUnityColumnsFromDeltaSchema(fields));

    LOG_DEBUG(log, "Creating table {}.{}.{} at `{}` in Unity catalog", warehouse, namespace_name, table_name, table_location);

    std::ostringstream body_str; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    body_str.exceptions(std::ios::failbit);
    body->stringify(body_str);

    try
    {
        auto response = postJSONRequest(
            TABLES_ENDPOINT,
            [body_serialized = body_str.str()](DB::WriteBuffer & out) { DB::writeString(body_serialized, out); });
        LOG_TEST(log, "Unity createTable response: {}", response.second);
    }
    catch (...)
    {
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Failed to create table {}.{} in Unity catalog: {}",
            namespace_name, table_name, DB::getCurrentExceptionMessage(/* with_stacktrace */ false));
    }
}

std::optional<std::string> UnityV2Catalog::getDefaultTableLocation(
    const std::string & namespace_name,
    const std::string & table_name) const
{
    checkNamespaceExists(namespace_name);

    auto json = getJSONRequest(std::filesystem::path{SCHEMAS_ENDPOINT} / fmt::format("{}.{}", warehouse, namespace_name)).first;
    const auto & object = json.extract<Poco::JSON::Object::Ptr>();

    /// Only Unity on Databricks reports a location for a schema; the open-source server does not,
    /// and then the table engine arguments have to name the location explicitly.
    if (!hasValueAndItsNotNone("storage_location", object))
    {
        LOG_DEBUG(log, "Schema {}.{} has no storage location", warehouse, namespace_name);
        return std::nullopt;
    }

    return std::string(std::filesystem::path(object->get("storage_location").extract<String>()) / table_name);
}

void UnityV2Catalog::createNamespaceIfNotExists(const String & namespace_name) const
{
    checkNamespaceExists(namespace_name);
}

void UnityV2Catalog::dropTable(const String & namespace_name, const String & table_name, bool delete_data) const
{
    auto full_table_name = fmt::format("{}.{}.{}", warehouse, namespace_name, table_name);

    /// Databricks decides what happens to the data: a managed table loses it, an external table keeps it.
    /// The drop goes ahead only when `iceberg_delete_data_on_drop` agrees with that.
    const auto table_type = getTableType(full_table_name);

    /// A Databricks pipeline owns a streaming table or a materialized view, and a drop purges its managed storage.
    if (isStreamingTableOrMaterializedView(table_type))
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "Table {}.{} has table_type {} in Unity catalog. ClickHouse does not drop tables of this type, drop it in Databricks",
            namespace_name, table_name, table_type);

    /// The data fate on drop is known only for these types.
    if (!READABLE_TABLE_TYPES.contains(table_type))
        throw DB::Exception(
            DB::ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot drop table {}.{} because it has table_type {} in Unity catalog. Droppable table types are: [{}]",
            namespace_name, table_name, table_type, fmt::join(READABLE_TABLE_TYPES, ", "));

    const bool data_will_be_deleted = table_type == "MANAGED";
    if (data_will_be_deleted != delete_data)
        throw DB::Exception(
            DB::ErrorCodes::SUPPORT_IS_DISABLED,
            "Table {}.{} has table_type {} in Unity catalog, so Databricks {} its data on drop. "
            "Set `iceberg_delete_data_on_drop` to {} to drop it",
            namespace_name, table_name, table_type, data_will_be_deleted ? "deletes" : "keeps", data_will_be_deleted ? 1 : 0);

    LOG_DEBUG(log, "Dropping table {} from Unity catalog", full_table_name);

    try
    {
        deleteRequest(std::filesystem::path{TABLES_ENDPOINT} / full_table_name);
    }
    catch (...)
    {
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Failed to drop table {}.{} from Unity catalog: {}",
            namespace_name, table_name, DB::getCurrentExceptionMessage(/* with_stacktrace */ false));
    }
}

String UnityV2Catalog::getTableType(const String & full_table_name) const
{
    auto json = getJSONRequest(std::filesystem::path{TABLES_ENDPOINT} / full_table_name).first;
    const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();
    if (!hasValueAndItsNotNone("table_type", object))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Unity catalog did not report the table_type of table {}", full_table_name);
    return object->get("table_type").extract<String>();
}

bool UnityV2Catalog::updateMetadata(
    const String & namespace_name,
    const String & table_name,
    const String & new_metadata_path,
    const String & base_catalog_metadata_location,
    Poco::JSON::Object::Ptr new_snapshot,
    Poco::JSON::Object::Ptr new_metadata) const
{
    /// `false` means a commit conflict (HTTP 409) and the caller retries, so the result is passed through unchanged.
    return requestWithRetry([&](bool force_refresh)
    {
        return getIcebergRestCatalog(force_refresh)->updateMetadata(namespace_name, table_name, new_metadata_path, base_catalog_metadata_location, new_snapshot, new_metadata);
    });
}

bool UnityV2Catalog::updateSchema(
    const String & namespace_name,
    const String & table_name,
    const String & new_metadata_path,
    const String & base_catalog_metadata_location,
    Poco::JSON::Object::Ptr new_schema,
    Int32 previous_schema_id) const
{
    return requestWithRetry([&](bool force_refresh)
    {
        return getIcebergRestCatalog(force_refresh)->updateSchema(namespace_name, table_name, new_metadata_path, base_catalog_metadata_location, new_schema, previous_schema_id);
    });
}

Poco::JSON::Object::Ptr UnityV2Catalog::removeSnapshots(
    const String & namespace_name,
    const String & table_name,
    Poco::JSON::Object::Ptr base_metadata,
    const std::vector<Int64> & snapshot_ids,
    const std::vector<String> & ref_names) const
{
    /// `nullptr` means a commit conflict (HTTP 409) and the caller retries, so the result is passed through unchanged.
    return requestWithRetry([&](bool force_refresh)
    {
        return getIcebergRestCatalog(force_refresh)->removeSnapshots(namespace_name, table_name, base_metadata, snapshot_ids, ref_names);
    });
}

void UnityV2Catalog::getTableMetadata(
    const std::string & namespace_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    if (!tryGetTableMetadata(namespace_name, table_name, result))
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "No response from Unity catalog");
}

bool UnityV2Catalog::tryGetTableMetadata(
    const std::string & schema_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    auto full_table_name = fmt::format("{}.{}.{}", warehouse, schema_name, table_name);

    Poco::Dynamic::Var json;
    try
    {
        json = getJSONRequest(std::filesystem::path{TABLES_ENDPOINT} / full_table_name).first;
    }
    catch (const DB::HTTPException & e)
    {
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            throw;

        LOG_DEBUG(log, "Unity table {} does not exist", full_table_name);
        return false;
    }
    Poco::JSON::Object::Ptr object = json.extract<Poco::JSON::Object::Ptr>();

    if (!hasValueAndItsNotNone("name", object) || object->get("name").extract<String>() != table_name)
        return false;

    if (isStreamingTableOrMaterializedView(object))
    {
        /// Without the managed description, the default one still gives the columns.
        auto [managed_object, databricks_error] = tryGetStreamingTableOrMaterializedViewAsManaged(full_table_name);
        if (managed_object)
            object = managed_object;
        else
            result.setTableIsNotReadable(fmt::format(
                "Cannot read table `{}` because it has table_type '{}' and Databricks does not describe it as a managed table: {}",
                full_table_name, object->get("table_type").extract<String>(), databricks_error));
    }

    auto table_format = detectTableFormat(object);
    result.setTableFormat(table_format);

    if (!hasReadableTableType(object))
    {
        /// Fall through to the Delta arm: it fills the location and schema
        /// best-effort, so the table stays listed with its columns.
        result.setTableIsNotReadable(fmt::format(
            "Cannot read table `{}` because it has table_type '{}'. "
            "Readable table types are: [{}]",
            full_table_name, object->get("table_type").extract<String>(),
            fmt::join(READABLE_TABLE_TYPES, ", ")));
    }
    else if (table_format == DataLakeTableFormat::ICEBERG)
    {
        /// The Unity tables API describes the table but does not serve its Iceberg metadata;
        /// Databricks exposes that only through the Iceberg REST catalog endpoint.
        /// See https://docs.databricks.com/aws/en/external-access/iceberg
        try
        {
            /// Covers `getIcebergRestCatalog`: the `RestCatalog` constructor fetches `/v1/config`.
            return requestWithRetry([&](bool force_refresh)
            {
                return getIcebergRestCatalog(force_refresh)->tryGetTableMetadata(schema_name, table_name, result);
            });
        }
        catch (...)
        {
            /// Status codes for a refused request are undocumented, so any failure marks the table unreadable.
            std::string iceberg_rest_url = std::filesystem::path(base_url_str) / "iceberg-rest";
            auto reason = PreformattedMessage::create(
                "Cannot read Iceberg table `{}`: the Unity Iceberg REST endpoint `{}` returned an error: {}. "
                "Reading managed Iceberg tables from Unity requires 'External data access' to be enabled on the metastore "
                "and the `EXTERNAL USE SCHEMA` privilege for the principal; "
                "check these if the error above indicates a permission problem.",
                full_table_name, iceberg_rest_url, DB::getCurrentExceptionMessage(false));
            LOG_DEBUG(log, reason);
            result.setTableIsNotReadable(reason.text);
            return true;
        }
    }

    return tryGetDeltaTableMetadata(full_table_name, object, result);
}

bool UnityV2Catalog::tryGetDeltaTableMetadata(
    const std::string & full_table_name,
    const Poco::JSON::Object::Ptr & object,
    TableMetadata & result) const
{
    if (result.requiresLocation())
    {
        if (hasValueAndItsNotNone("storage_location", object))
        {
            result.setLocation(object->get("storage_location").extract<String>());
        }
        else
        {
            result.setTableIsNotReadable(fmt::format(
                "Cannot read table `{}` because it doesn't have storage location. "
                "It means that it's not a DeltaLake table, and it's unreadable with Unity catalog in ClickHouse",
                full_table_name));
        }
    }

    if (hasValueAndItsNotNone("data_source_format", object))
    {
        if (!DELTA_READER_FORMATS.contains(object->get("data_source_format").extract<String>()))
        {
            result.setTableIsNotReadable(fmt::format(
                "Cannot read table `{}` as Delta because it has data_source_format '{}'",
                full_table_name, object->get("data_source_format").extract<String>()));
        }
    }
    else if (!hasCompatDeltaSecurableKind(object))
    {
        result.setTableIsNotReadable(fmt::format(
            "Cannot read table `{}` because it has no information about data_source_format",
            full_table_name));
    }

#if !USE_DELTA_KERNEL_RS
    if (result.isDefaultReadableTable())
        result.setTableIsNotReadable(fmt::format(
            "Cannot read Delta Lake table `{}` because the server is built without delta-kernel-rs", full_table_name));
#endif

    LOG_DEBUG(log, "Processing Delta table {} is default readable {}", full_table_name, result.isDefaultReadableTable());

    if (result.requiresSchema())
    {
        DB::NamesAndTypesList schema;
        try
        {
            auto columns_json = object->getArray("columns");
            for (size_t i = 0; i < columns_json->size(); ++i)
            {
                const auto column_json = columns_json->get(static_cast<int>(i)).extract<Poco::JSON::Object::Ptr>();
                std::string name = column_json->getValue<String>("name");
                auto is_nullable = column_json->getValue<bool>("nullable");
                const auto type_json_str = column_json->get("type_json").extract<String>();
                DB::DataTypePtr data_type;

                try
                {
                    /// OSS Unity catalog reports a simple type as a bare quoted name, such as `"integer"`,
                    /// where Databricks reports the JSON object every type gets there. Both forms occur.
                    if (type_json_str.starts_with("\"") && type_json_str.ends_with("\"") && !type_json_str.contains('{'))
                    {
                        /// A lone `"` both starts and ends with a quote: its name is empty, which raises `BAD_ARGUMENTS` below.
                        String type_name = type_json_str.size() >= 2 ? type_json_str.substr(1, type_json_str.size() - 2) : String{};
                        auto data_type_from_str = DB::getDeltaLakeSimpleTypeByName(type_name);
                        data_type = is_nullable ? makeNullable(data_type_from_str) : data_type_from_str;
                    }
                    else
                    {
                        Poco::JSON::Parser parser;
                        auto parsed_json_type = parser.parse(type_json_str);
                        data_type = DB::getDeltaLakeFieldType(
                            parsed_json_type.extract<Poco::JSON::Object::Ptr>(), "type", is_nullable);
                    }
                }
                catch (DB::Exception & e)
                {
                    e.addMessage("while parsing the type of column `{}` of Delta table `{}`: {}",
                        name, full_table_name, type_json_str);
                    throw;
                }
                schema.push_back({name, data_type});
            }
            LOG_TEST(log, "Parsed schema: {}", schema.toString());
        }
        catch (...)
        {
            /// Tables that are not Delta can use types ClickHouse has no mapping for, such as the
            /// Databricks `NULL` type. They are unreadable anyway, so keep them listed without a
            /// schema instead of failing the whole catalog; `SHOW CREATE TABLE` then reports no columns.
            if (result.isDefaultReadableTable())
                throw;

            LOG_DEBUG(
                log,
                "Cannot read table `{}` because of schema parsing exception `{}`, "
                "but it is not a Delta table, so we ignore this error",
                full_table_name, DB::getCurrentExceptionMessage(false));
            return true;
        }

        result.setSchema(schema);
    }

    /// The UUID is what `getCredentialsConfigurationCallback` uses to refresh expired credentials.
    if (hasValueAndItsNotNone("table_id", object))
        result.setTableUUID(object->get("table_id").extract<String>());

    if (result.isDefaultReadableTable() && result.requiresCredentials())
    {
        const auto storage_type = parseStorageTypeFromLocation(result.getLocation());
        if (auto credentials = getDeltaCredentials(object->get("table_id"), storage_type, "READ"))
            result.setStorageCredentials(credentials);
    }

    return true;
}

std::shared_ptr<IStorageCredentials> UnityV2Catalog::getDeltaCredentials(
    const std::string & table_id, StorageType storage_type, const std::string & operation) const
{
    LOG_DEBUG(log, "Getting {} credentials for table {}", operation, table_id);
    if (storage_type != StorageType::S3 && storage_type != StorageType::Azure)
        return nullptr;

    Poco::JSON::Object request_body;
    request_body.set("table_id", table_id);
    request_body.set("operation", operation);

    std::ostringstream request_body_str; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    request_body_str.exceptions(std::ios::failbit);
    request_body.stringify(request_body_str);

    auto callback = [body_serialized = request_body_str.str()](DB::WriteBuffer & out) { DB::writeString(body_serialized, out); };

    auto [json, _] = postJSONRequest(TEMPORARY_CREDENTIALS_ENDPOINT, callback);
    const Poco::JSON::Object::Ptr & response = json.extract<Poco::JSON::Object::Ptr>();

    switch (storage_type)
    {
        case StorageType::S3:
            return parseS3Credentials(response);
        case StorageType::Azure:
            return parseAzureCredentials(response);
        default:
            return nullptr;
    }
}

std::shared_ptr<IStorageCredentials> UnityV2Catalog::parseS3Credentials(const Poco::JSON::Object::Ptr & response) const
{
    if (!hasValueAndItsNotNone("aws_temp_credentials", response))
        return nullptr;

    const Poco::JSON::Object::Ptr & creds_object = response->getObject("aws_temp_credentials");
    return std::make_shared<S3Credentials>(
        creds_object->get("access_key_id").extract<String>(),
        creds_object->get("secret_access_key").extract<String>(),
        creds_object->get("session_token").extract<String>());
}

std::shared_ptr<IStorageCredentials> UnityV2Catalog::parseAzureCredentials(const Poco::JSON::Object::Ptr & response) const
{
    if (!hasValueAndItsNotNone("azure_user_delegation_sas", response))
        return nullptr;

    const Poco::JSON::Object::Ptr & creds_object = response->getObject("azure_user_delegation_sas");
    return std::make_shared<AzureCredentials>(creds_object->get("sas_token").extract<String>());
}

/// Only S3 refreshes credentials: `StorageAzureConfiguration::createObjectStorage` discards the callback.
ICatalog::CredentialsRefreshCallback UnityV2Catalog::getCredentialsConfigurationCallback(
    const DB::StorageID & table_id, const TableMetadata & table_metadata)
{
    /// Iceberg credentials are vended by the Iceberg REST catalog.
    if (table_metadata.getTableFormat() == DataLakeTableFormat::ICEBERG)
    {
        /// `self` keeps catalog alive while S3 client holds this callback.
        return [this, self = shared_from_this(), table_id, table_metadata]() -> std::shared_ptr<IStorageCredentials>
        {
            /// Resolved per call, because refreshing the token replaces `iceberg_rest_catalog`.
            return requestWithRetry([&](bool force_refresh) -> std::shared_ptr<IStorageCredentials>
            {
                auto rest_catalog = getIcebergRestCatalog(force_refresh);
                auto refresh = rest_catalog->getCredentialsConfigurationCallback(table_id, table_metadata);
                return refresh ? (*refresh)() : nullptr;
            });
        };
    }

    /// Delta tables refresh using table_uuid and the TEMPORARY_TABLE_CREDENTIALS endpoint.
    const auto table_uuid = table_metadata.getTableUUID();
    if (!table_uuid)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Cannot build a Unity credentials refresh callback for `{}`: the catalog returned no table_id",
            table_id.getNameForLogs());

    return getDeltaCredentialsCallback(*table_uuid, "READ");
}

/// `StorageID::uuid` of a `DataLakeCatalog` table is the `table_id` returned by Unity.
ICatalog::CredentialsRefreshCallback UnityV2Catalog::getWriteCredentialsConfigurationCallback(const DB::StorageID & table_id)
{
    if (table_id.uuid == DB::UUIDHelpers::Nil)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Cannot build a Unity credentials refresh callback for `{}`: the table has no UUID",
            table_id.getNameForLogs());

    return getDeltaCredentialsCallback(DB::toString(table_id.uuid), "READ_WRITE");
}

ICatalog::CredentialsRefreshCallback UnityV2Catalog::getDeltaCredentialsCallback(const std::string & unity_table_id, const std::string & operation)
{
    /// `self` keeps catalog alive while S3 client holds this callback.
    return [this, self = shared_from_this(), unity_table_id, operation]() -> std::shared_ptr<IStorageCredentials>
    {
        LOG_DEBUG(log, "Update {} credentials in the catalog", operation);

        return getDeltaCredentials(unity_table_id, StorageType::S3, operation);
    };
}

std::shared_ptr<RestCatalog> UnityV2Catalog::getIcebergRestCatalog(bool force_refresh) const
{
    DB::SecretString token;
    std::string rest_auth_header;
    {
        std::lock_guard lock(token_mutex);
        if (iceberg_rest_catalog && !force_refresh)
            return iceberg_rest_catalog;

        if (auth_header)
            rest_auth_header = fmt::format("{}:{}", auth_header->name, auth_header->value);
        else
        {
            /// On `force_refresh` this resets `iceberg_rest_catalog`, so the catalog below embeds the new token.
            ensureBearerToken(force_refresh);
            token = access_token->token;
            /// Empty token: keep the embedded catalog anonymous too.
            if (!token.empty())
                rest_auth_header = fmt::format("Authorization: Bearer {}", token);
        }
    }

    std::string iceberg_rest_url = std::filesystem::path(base_url_str) / "iceberg-rest";

    /// Built outside `token_mutex`: the `RestCatalog` ctor fetches `/v1/config` over the network,
    /// and holding the lock there would stall every Delta request waiting in `getBearerToken`.
    ///
    /// UnityV2Catalog owns the token and the construction of the auth_header. Omit the other oauth settings --
    /// they are only used to construct the oauth_header, so they don't need to be consumed by RestCatalog.
    auto catalog = std::make_shared<RestCatalog>(
        warehouse,
        iceberg_rest_url,
        /* catalog_credential= */ "",
        /* auth_scope= */ "",
        rest_auth_header,
        /* oauth_server_uri= */ "",
        /* oauth_server_use_request_body= */ false,
        /// Unity namespaces are single-level schemas. Only matters for namespace listing, which this catalog never does.
        /* flat_namespaces= */ true,
        getContext(),
        snapshot_loading_mode);

    std::lock_guard lock(token_mutex);
    /// A concurrent refresh may have replaced the token meanwhile; a catalog built on the old one must not be cached.
    if (auth_header || (access_token && access_token->token == token))
        iceberg_rest_catalog = catalog;

    return catalog;
}

CatalogTables UnityV2Catalog::getTablesForSchema(const std::string & schema, size_t limit) const
{
    Poco::URI::QueryParameters params;
    params.push_back({"catalog_name", warehouse});
    params.push_back({"schema_name", schema});
    params.push_back({"max_results", DB::toString(limit)});

    CatalogTables tables;
    std::unordered_set<String> seen_tokens;
    do
    {
        String json_str;
        Poco::Dynamic::Var json;
        try
        {
            std::tie(json, json_str) = getJSONRequest(TABLES_ENDPOINT, params);
            const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

            /// A page may be empty (the "tables" field is omitted) while more pages exist,
            /// so fall through to the next_page_token check.
            if (hasValueAndItsNotNone("tables", object))
            {
                auto tables_object = object->get("tables").extract<Poco::JSON::Array::Ptr>();
                if (!tables_object)
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot parse result");

                for (size_t i = 0; i < tables_object->size(); ++i)
                {
                    auto current_table_json = tables_object->get(static_cast<int>(i)).extract<Poco::JSON::Object::Ptr>();
                    const auto table_name = current_table_json->get("name").extract<String>();
                    auto qualified_name = fmt::format("{}.{}", schema, table_name);

                    /// These table types need a second request with additional query parameters.
                    if (isStreamingTableOrMaterializedView(current_table_json))
                    {
                        if (auto managed_json = tryGetStreamingTableOrMaterializedViewAsManaged(fmt::format("{}.{}", warehouse, qualified_name)).first)
                            current_table_json = managed_json;
                    }

                    const auto table_format = detectTableFormat(current_table_json);
                    /// Delta needs `storage_location` from this response, while an Iceberg table
                    /// gets its location from the Iceberg REST catalog instead.
                    const bool has_location = table_format == DataLakeTableFormat::ICEBERG
                        || hasValueAndItsNotNone("storage_location", current_table_json);

                    tables.push_back(CatalogTable{
                        .name = qualified_name,
                        .is_readable = table_format != DataLakeTableFormat::UNKNOWN
                            && has_location
                            && hasReadableTableType(current_table_json),
                    });

                    if (limit && tables.size() >= limit)
                        break;
                }
            }

            if (limit && tables.size() >= limit)
                break;

            if (hasValueAndItsNotNone("next_page_token", object))
            {
                auto continuation_token = object->get("next_page_token").extract<String>();
                if (continuation_token.empty())
                    break;
                checkUnityPageTokenIsNew(seen_tokens, continuation_token, fmt::format("the tables of schema `{}.{}`", warehouse, schema));

                if (params.size() == 4)
                    params.pop_back();
                params.push_back({"page_token", continuation_token});
            }
            else
            {
                break;
            }
        }
        catch (DB::Exception & e)
        {
            e.addMessage("while parsing JSON: " + json_str);
            throw;
        }
    } while (true);

    return tables;
}

ICatalog::Namespaces UnityV2Catalog::getSchemas(const std::string & base_prefix, size_t limit) const
{
    Poco::URI::QueryParameters params;
    params.push_back({"catalog_name", warehouse});

    ICatalog::Namespaces schemas;
    std::unordered_set<String> seen_tokens;
    do
    {
        String json_str;
        Poco::Dynamic::Var json;
        try
        {
            std::tie(json, json_str) = getJSONRequest(SCHEMAS_ENDPOINT, params);
            const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

            /// A page may be empty (the "schemas" field is omitted) while more pages exist,
            /// so fall through to the next_page_token check.
            if (hasValueAndItsNotNone("schemas", object))
            {
                auto schemas_object = object->get("schemas").extract<Poco::JSON::Array::Ptr>();
                if (!schemas_object)
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot parse result");

                for (size_t i = 0; i < schemas_object->size(); ++i)
                {
                    auto schema_info = schemas_object->get(static_cast<int>(i)).extract<Poco::JSON::Object::Ptr>();
                    if (!isUnitySchemaOfCatalog(schema_info, warehouse))
                        continue;
                    auto schema_name = parseFullSchemaName(schema_info->get("full_name").extract<String>());

                    if (schema_name.schema_name.starts_with(base_prefix))
                        schemas.push_back(schema_name.schema_name);

                    if (limit && schemas.size() >= limit)
                        break;
                }
            }

            if (limit && schemas.size() >= limit)
                break;

            if (hasValueAndItsNotNone("next_page_token", object))
            {
                auto continuation_token = object->get("next_page_token").extract<String>();
                if (continuation_token.empty())
                    break;
                checkUnityPageTokenIsNew(seen_tokens, continuation_token, fmt::format("the schemas of catalog `{}`", warehouse));

                if (params.size() == 2)
                    params.pop_back();
                params.push_back({"page_token", continuation_token});
            }
            else
            {
                break;
            }
        }
        catch (DB::Exception & e)
        {
            e.addMessage("while parsing JSON: " + json_str);
            throw;
        }
    } while (true);

    return schemas;
}

}

#endif
