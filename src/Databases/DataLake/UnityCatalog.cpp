#include <Databases/DataLake/UnityCatalog.h>
#include <Interpreters/StorageID.h>
#include <Core/UUID.h>

#if USE_PARQUET

#include <DataTypes/DataTypeNullable.h>
#include <Poco/URI.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>
#include <Common/checkStackSize.h>
#include <Common/CurrentThread.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <sstream>
#include <Core/NamesAndTypes.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaSchemaJSON.h>
#include <Databases/DataLake/StorageCredentials.h>
#include <Databases/DataLake/UnityCatalogUtils.h>
#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event DataLakeUnityCatalogGetTables;
    extern const Event DataLakeUnityCatalogGetTablesMicroseconds;
    extern const Event DataLakeUnityCatalogGetTable;
    extern const Event DataLakeUnityCatalogGetTableMicroseconds;
    extern const Event DataLakeUnityCatalogGetTableMetadata;
    extern const Event DataLakeUnityCatalogGetTableMetadataMicroseconds;
    extern const Event DataLakeUnityCatalogGetCredentials;
    extern const Event DataLakeUnityCatalogGetCredentialsMicroseconds;
    extern const Event DataLakeUnityCatalogGetSchemas;
    extern const Event DataLakeUnityCatalogGetSchemasMicroseconds;
}

namespace DB::ErrorCodes
{
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace DataLake
{

static const auto SCHEMAS_ENDPOINT = "schemas";
static const auto TABLES_ENDPOINT = "tables";
static const auto TEMPORARY_CREDENTIALS_ENDPOINT = "temporary-table-credentials";

/// A Unity table is readable only if it is a DeltaLake table. `securable_kind`,
/// `data_source_format` and `storage_location` are in the bulk listing, so this matches `tryGetTableMetadata`.
static bool isReadableUnityTable(const Poco::JSON::Object::Ptr & table)
{
    return hasValueAndItsNotNone("storage_location", table) && isUnityDeltaTable(table);
}

struct UnityCatalogFullSchemaName
{
    std::string catalog_name;
    std::string schema_name;
};

static UnityCatalogFullSchemaName parseFullSchemaName(const std::string & full_name)
{
    auto first_dot = full_name.find('.');
    auto catalog_name = full_name.substr(0, first_dot);
    auto schema = full_name.substr(first_dot + 1);
    return UnityCatalogFullSchemaName{.catalog_name = catalog_name, .schema_name = schema};
}

std::pair<Poco::Dynamic::Var, std::string> UnityCatalog::getJSONRequest(const std::string & route, const Poco::URI::QueryParameters & params) const
{
    const auto & context = getContext();
    return makeHTTPRequestAndReadJSON(base_url / route, context, bearer_token, params);
}

std::pair<Poco::Dynamic::Var, std::string> UnityCatalog::postJSONRequest(const std::string & route, std::function<void(DB::WriteBuffer &)> out_stream_callaback) const
{
    const auto & context = getContext();
    /// Some Unity servers reject a POST whose body has no explicit `Content-Type: application/json`
    /// (they respond with HTTP 500), so set it explicitly.
    DB::HTTPHeaderEntries headers{{"Content-Type", "application/json"}};
    return makeHTTPRequestAndReadJSON(base_url / route, context, bearer_token, {}, headers, Poco::Net::HTTPRequest::HTTP_POST, out_stream_callaback);
}

bool UnityCatalog::empty() const
{
    auto all_schemas = getSchemas("");
    for (const auto & schema : all_schemas)
    {
        if (!getTablesForSchemaIfExists(schema, 1).empty())
            return false;
    }

    return true;
}

CatalogTables UnityCatalog::getTables() const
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

DataLake::ICatalog::Namespaces UnityCatalog::getNamespaces() const
{
    /// Unity schemas are flat — they cannot contain nested namespaces.
    return getSchemas("");
}

CatalogTables UnityCatalog::listTablesInNamespaceDirect(const std::string & namespace_name) const
{
    return getTablesForSchemaIfExists(namespace_name);
}

void UnityCatalog::getTableMetadata(
    const std::string & namespace_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    if (!tryGetTableMetadata(namespace_name, table_name, result))
        throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "No response from unity catalog");
}

Poco::JSON::Object::Ptr UnityCatalog::requestCredentials(const String & table_id, const String & operation) const
{
    Poco::JSON::Object request_body;
    request_body.set("table_id", table_id);
    request_body.set("operation", operation);

    std::ostringstream request_body_str; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    request_body_str.exceptions(std::ios::failbit);
    request_body.stringify(request_body_str);

    auto callback = [body = request_body_str.str()](DB::WriteBuffer & out) { DB::writeString(body, out); };
    ProfileEvents::increment(ProfileEvents::DataLakeUnityCatalogGetCredentials);
    auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::DataLakeUnityCatalogGetCredentialsMicroseconds);
    auto [json, _] = postJSONRequest(TEMPORARY_CREDENTIALS_ENDPOINT, callback);
    return json.extract<Poco::JSON::Object::Ptr>();
}

std::shared_ptr<IStorageCredentials> UnityCatalog::parseS3Credentials(const Poco::JSON::Object::Ptr & response) const
{
    if (!hasValueAndItsNotNone("aws_temp_credentials", response))
        return nullptr;

    const Poco::JSON::Object::Ptr & creds_object = response->getObject("aws_temp_credentials");
    return std::make_shared<S3Credentials>(
        creds_object->get("access_key_id").extract<String>(),
        creds_object->get("secret_access_key").extract<String>(),
        creds_object->get("session_token").extract<String>());
}

std::shared_ptr<IStorageCredentials> UnityCatalog::parseAzureCredentials(const Poco::JSON::Object::Ptr & response) const
{
    if (!hasValueAndItsNotNone("azure_user_delegation_sas", response))
        return nullptr;

    const Poco::JSON::Object::Ptr & creds_object = response->getObject("azure_user_delegation_sas");
    return std::make_shared<AzureCredentials>(
        creds_object->get("sas_token").extract<String>());
}

void UnityCatalog::getCredentials(const String & table_id, TableMetadata & metadata) const
{
    LOG_DEBUG(log, "Getting credentials for table {}", table_id);
    auto storage_type = parseStorageTypeFromLocation(metadata.getLocation());
    if (storage_type != StorageType::S3 && storage_type != StorageType::Azure)
        return;

    auto response = requestCredentials(table_id, "READ");

    std::shared_ptr<IStorageCredentials> creds;
    switch (storage_type)
    {
    case StorageType::S3:
        creds = parseS3Credentials(response);
        break;
    case StorageType::Azure:
        creds = parseAzureCredentials(response);
        break;
    default:
        break;
    }
    if (creds)
        metadata.setStorageCredentials(creds);
}

bool UnityCatalog::tryGetTableMetadata(
    const std::string & schema_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    auto full_table_name = warehouse + "." + schema_name + "." + table_name;
    Poco::Dynamic::Var json;
    std::string json_str;
    try
    {
        {
            ProfileEvents::increment(ProfileEvents::DataLakeUnityCatalogGetTableMetadata);
            auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::DataLakeUnityCatalogGetTableMetadataMicroseconds);
            std::tie(json, json_str) = getJSONRequest(std::filesystem::path{TABLES_ENDPOINT} / full_table_name);
        }
        const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();
        if (hasValueAndItsNotNone("name", object) && object->get("name").extract<String>() == table_name)
        {
            std::string location;
            if (result.requiresLocation())
            {
                if (hasValueAndItsNotNone("storage_location", object))
                {
                    location = object->get("storage_location").extract<String>();
                    result.setLocation(location);
                }
                else
                {
                    result.setTableIsNotReadable(fmt::format("Cannot read table `{}` because it doesn't have storage location. " \
                        "It means that it's not a DeltaLake table, and it's unreadable with Unity catalog in ClickHouse", full_table_name));
                }

            }

            bool has_securable_kind = hasValueAndItsNotNone("securable_kind", object);
            bool has_data_source_format = hasValueAndItsNotNone("data_source_format", object);
            if (has_securable_kind && !UNITY_DELTA_SECURABLE_KINDS.contains(object->get("securable_kind").extract<String>()))
            {
                result.setTableIsNotReadable(fmt::format("Cannot read table `{}` because it has unsupported securable_kind: '{}'. " \
                    "It means that it's unreadable with Unity catalog in ClickHouse, readable tables are: [{}]",
                    full_table_name, object->get("securable_kind").extract<String>(), fmt::join(UNITY_DELTA_SECURABLE_KINDS, ", ")));
            }

            if (has_data_source_format && object->get("data_source_format").extract<String>() != UNITY_DELTA_DATA_SOURCE_FORMAT)
            {
                result.setTableIsNotReadable(fmt::format("Cannot read table `{}` because it has unsupported data_source_format '{}'. " \
                    "It means that it's unreadable with Unity catalog in ClickHouse, readable tables must have data_source_format == '{}'",
                    full_table_name, object->get("data_source_format").extract<String>(), UNITY_DELTA_DATA_SOURCE_FORMAT));
            }

            if (!has_data_source_format && !has_securable_kind)
            {
                result.setTableIsNotReadable(fmt::format("Cannot read table `{}` because it has no information about data_source_format or securable_kind. " \
                    "It means that it's unreadable with Unity catalog in ClickHouse", full_table_name));
            }

#if !USE_DELTA_KERNEL_RS
            if (result.isDefaultReadableTable())
                result.setTableIsNotReadable(fmt::format(
                    "Cannot read Delta Lake table `{}` because the server is built without delta-kernel-rs", full_table_name));
#endif

            LOG_DEBUG(log, "Processing table {} is default readable {}", table_name, result.isDefaultReadableTable());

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
                        /// NOTE: Weird case with OSS Unity catalog, when instead of JSON for simple we have just string with type name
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
                            data_type = DB::getDeltaLakeFieldType(parsed_json_type.extract<Poco::JSON::Object::Ptr>(), "type", is_nullable);
                        }
                        schema.push_back({name, data_type});
                    }
                    LOG_TEST(log, "Parsed schema: {}", schema.toString());
                }
                catch (...)
                {
                    /// Non-delta tables can have very weird datatypes in schemas like https://docs.databricks.com/aws/en/sql/language-manual/data-types/null-type
                    /// We still don't know how to read them so we can ignore absence of schema and return weird output for SHOW CREATE TABLE.
                    if (!result.isDefaultReadableTable())
                    {
                        LOG_DEBUG(
                            log, "Cannot read table `{}` because of schema parsing exception `{}`, but it is not delta table, so we ignore this error",
                            full_table_name, DB::getCurrentExceptionMessage(false));
                        return true;
                    }

                    throw;
                }

                result.setSchema(schema);
            }
            else
            {
                LOG_DEBUG(log, "Doesn't require schema");
            }

            if (hasValueAndItsNotNone("table_id", object))
                result.setTableUUID(object->get("table_id").extract<String>());

            if (result.isDefaultReadableTable() && result.requiresCredentials())
                getCredentials(object->get("table_id"), result);

            return true;
        }
        return false;
    }
    catch (DB::Exception & e)
    {
        e.addMessage("while parsing JSON: " + json_str);
        throw;
    }
}

void UnityCatalog::createTable(
    const String & namespace_name,
    const String & table_name,
    const String & table_location,
    Poco::JSON::Object::Ptr metadata_content) const
{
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

bool UnityCatalog::existsTable(const std::string & schema_name, const std::string & table_name) const
{
    String json_str;
    Poco::Dynamic::Var json;
    try
    {
        {
            ProfileEvents::increment(ProfileEvents::DataLakeUnityCatalogGetTable);
            auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::DataLakeUnityCatalogGetTableMicroseconds);
            std::tie(json, json_str) = getJSONRequest(std::filesystem::path{TABLES_ENDPOINT} / (warehouse + "." + schema_name + "." + table_name));
        }
        const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();
        if (hasValueAndItsNotNone("name", object) && object->get("name").extract<String>() == table_name)
            return true;
        return false;
    }
    catch (const DB::HTTPException & e)
    {
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            throw;

        /// Unity answers 404 for a missing table, but the OSS server also maps CATALOG_NOT_FOUND and
        /// SCHEMA_NOT_FOUND to 404 (io.unitycatalog.server.exception.ErrorCode), and the response body's
        /// `error_code` is not available on HTTPException, so a 404 alone cannot tell an absent table from a
        /// misconfigured `warehouse`/namespace. Probe the schema to disambiguate: if it exists the table is
        /// genuinely absent, otherwise the catalog or schema is misconfigured -- which must stay an error
        /// rather than masquerade as an empty database (it backs `EXISTS TABLE`, `DROP ... IF EXISTS` and the
        /// pre-CREATE existence check). Every other status (401, 403, expired token, 5xx) keeps propagating.
        checkNamespaceExists(schema_name);
        LOG_DEBUG(log, "Unity table {}.{}.{} does not exist", warehouse, schema_name, table_name);
        return false;
    }
    catch (DB::Exception & e)
    {
        e.addMessage("while parsing JSON: " + json_str);
        throw;
    }
}

std::optional<std::string> UnityCatalog::getDefaultTableLocation(
    const std::string & namespace_name,
    const std::string & table_name) const
{
    checkNamespaceExists(namespace_name);

    auto [json, json_str] = getJSONRequest(std::filesystem::path{SCHEMAS_ENDPOINT} / (warehouse + "." + namespace_name));
    const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

    /// Only Unity on Databricks reports a location for a schema; the open-source server does not,
    /// and then the table engine arguments have to name the location explicitly.
    if (!hasValueAndItsNotNone("storage_location", object))
    {
        LOG_DEBUG(log, "Schema {}.{} has no storage location", warehouse, namespace_name);
        return std::nullopt;
    }

    return std::string(std::filesystem::path(object->get("storage_location").extract<String>()) / table_name);
}

void UnityCatalog::createNamespaceIfNotExists(const String & namespace_name) const
{
    checkNamespaceExists(namespace_name);
}

bool UnityCatalog::schemaExists(const std::string & schema_name) const
{
    try
    {
        (void)getJSONRequest(std::filesystem::path{SCHEMAS_ENDPOINT} / (warehouse + "." + schema_name));
        return true;
    }
    catch (const DB::HTTPException & e)
    {
        if (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            return false;
        throw;
    }
}

void UnityCatalog::checkNamespaceExists(const std::string & schema_name) const
{
    if (!schemaExists(schema_name))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "DeltaLake catalog `{}` has no schema `{}` (or the catalog itself does not exist)",
            warehouse, schema_name);
}

CatalogTables UnityCatalog::getTablesForSchemaIfExists(const std::string & schema, size_t limit) const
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

CatalogTables UnityCatalog::getTablesForSchema(const std::string & schema, size_t limit) const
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
            {
                ProfileEvents::increment(ProfileEvents::DataLakeUnityCatalogGetTables);
                auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::DataLakeUnityCatalogGetTablesMicroseconds);
                std::tie(json, json_str) = getJSONRequest(TABLES_ENDPOINT, params);
            }
            const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

            /// A page may omit "tables" and still carry next_page_token, so fall through to the token check.
            if (hasValueAndItsNotNone("tables", object))
            {
                auto tables_object = object->get("tables").extract<Poco::JSON::Array::Ptr>();
                if (!tables_object)
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot parse result");

                for (size_t i = 0; i < tables_object->size(); ++i)
                {
                    const auto current_table_json = tables_object->get(static_cast<int>(i)).extract<Poco::JSON::Object::Ptr>();
                    const auto table_name = current_table_json->get("name").extract<String>();

                    tables.push_back(CatalogTable{
                        .name = schema + "." + table_name,
                        .is_readable = isReadableUnityTable(current_table_json),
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
    }
    while (true);

    return tables;
}

DataLake::ICatalog::Namespaces UnityCatalog::getSchemas(const std::string & base_prefix, size_t limit) const
{
    Poco::URI::QueryParameters params;
    params.push_back({"catalog_name", warehouse});

    DataLake::ICatalog::Namespaces schemas;
    std::unordered_set<String> seen_tokens;
    do
    {
        String json_str;
        Poco::Dynamic::Var json;

        try
        {
            {
                ProfileEvents::increment(ProfileEvents::DataLakeUnityCatalogGetSchemas);
                auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::DataLakeUnityCatalogGetSchemasMicroseconds);
                std::tie(json, json_str) = getJSONRequest(SCHEMAS_ENDPOINT, params);
            }
            const Poco::JSON::Object::Ptr & object = json.extract<Poco::JSON::Object::Ptr>();

            /// A page may omit "schemas" and still carry next_page_token, so fall through to the token check.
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
                    UnityCatalogFullSchemaName schema_name = parseFullSchemaName(schema_info->get("full_name").extract<String>());

                    if (schema_name.schema_name.starts_with(base_prefix))
                        schemas.push_back(schema_name.schema_name);

                    if (limit && schemas.size() > limit)
                        break;
                }
            }

            if (limit && schemas.size() > limit)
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

UnityCatalog::UnityCatalog(
    const std::string & catalog_,
    const std::string & base_url_,
    std::string_view catalog_credential_,
    DB::ContextPtr context_)
    : ICatalog(catalog_)
    , DB::WithContext(context_)
    , base_url(base_url_)
    , log(getLogger("UnityCatalog(" + catalog_ + ")"))
    , bearer_token(catalog_credential_)
{
}

/// getCredentialsConfigurationCallback method is supported only for S3 storage
ICatalog::CredentialsRefreshCallback UnityCatalog::getCredentialsConfigurationCallback(
    const DB::StorageID & table_id, const TableMetadata & table_metadata)
{
    const auto table_uuid = table_metadata.getTableUUID();
    if (!table_uuid)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Cannot build a Unity credentials refresh callback for `{}`: the catalog returned no table_id",
            table_id.getNameForLogs());

    return getCredentialsCallbackForOperation(*table_uuid, "READ");
}

/// `StorageID::uuid` of a `DataLakeCatalog` table is the `table_id` returned by Unity.
ICatalog::CredentialsRefreshCallback UnityCatalog::getWriteCredentialsConfigurationCallback(const DB::StorageID & table_id)
{
    if (table_id.uuid == DB::UUIDHelpers::Nil)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Cannot build a Unity credentials refresh callback for `{}`: the table has no UUID",
            table_id.getNameForLogs());

    return getCredentialsCallbackForOperation(DB::toString(table_id.uuid), "READ_WRITE");
}

ICatalog::CredentialsRefreshCallback UnityCatalog::getCredentialsCallbackForOperation(const String & unity_table_id, const String & operation)
{
    /// `self` keeps catalog alive while S3 client holds this callback.
    return [this, self = shared_from_this(), unity_table_id, operation] () -> std::shared_ptr<IStorageCredentials>
    {
        LOG_DEBUG(log, "Update {} credentials in the catalog", operation);

        return parseS3Credentials(requestCredentials(unity_table_id, operation));
    };
}


}

#endif
