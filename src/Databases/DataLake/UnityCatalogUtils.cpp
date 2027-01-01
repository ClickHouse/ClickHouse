#include <Databases/DataLake/UnityCatalogUtils.h>

#if USE_PARQUET

#include <unordered_set>
#include <Common/Exception.h>
#include <Core/UUID.h>
#include <Databases/DataLake/Common.h>
#include <DataTypes/DataTypesDecimal.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Poco/URI.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaSchemaJSON.h>
#include <Poco/String.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_UUID_MISMATCH;
    extern const int DATALAKE_DATABASE_ERROR;
}

namespace DataLake
{

/// Delta primitive type name (see `getDeltaLakeSimpleTypeByName`) -> Unity `ColumnTypeName`.
static std::string deltaPrimitiveToUnityTypeName(const std::string & delta_type)
{
    if (delta_type == "boolean") return "BOOLEAN";
    if (delta_type == "byte")    return "BYTE";
    if (delta_type == "short")   return "SHORT";
    if (delta_type == "integer") return "INT";
    if (delta_type == "long")    return "LONG";
    if (delta_type == "float")   return "FLOAT";
    if (delta_type == "double")  return "DOUBLE";
    if (delta_type == "date")    return "DATE";
    if (delta_type == "timestamp")     return "TIMESTAMP";
    if (delta_type == "timestamp_ntz") return "TIMESTAMP_NTZ";
    if (delta_type == "string")  return "STRING";
    if (delta_type == "binary")  return "BINARY";
    if (delta_type.starts_with("decimal(")) return "DECIMAL";
    throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Cannot map Delta type `{}` to a Unity column type", delta_type);
}

Poco::JSON::Array::Ptr buildUnityColumnsFromDeltaSchema(const Poco::JSON::Array::Ptr & fields)
{
    Poco::JSON::Array::Ptr columns = new Poco::JSON::Array;
    for (size_t i = 0; i < fields->size(); ++i)
    {
        auto field = fields->getObject(static_cast<int>(i));
        const String name = field->getValue<String>("name");
        const bool nullable = field->getValue<bool>("nullable");
        auto type_var = field->get("type");

        Poco::JSON::Object::Ptr column = new Poco::JSON::Object;
        column->set("name", name);
        column->set("nullable", nullable);
        column->set("position", static_cast<int>(i));

        int precision = 0;
        int scale = 0;
        String type_name;
        String type_text;
        String type_json;

        if (type_var.isString())
        {
            const String & delta_type = type_var.extract<String>();
            type_text = delta_type;
            type_json = '"' + delta_type + '"';
            type_name = deltaPrimitiveToUnityTypeName(delta_type);
            if (type_name == "DECIMAL")
            {
                const auto decimal_type = DB::getDeltaLakeSimpleTypeByName(delta_type);
                precision = static_cast<int>(DB::getDecimalPrecision(*decimal_type));
                scale = static_cast<int>(DB::getDecimalScale(*decimal_type));
            }
        }
        else
        {
            const auto & descriptor = type_var.extract<Poco::JSON::Object::Ptr>();
            const String kind = descriptor->getValue<String>("type");
            if (kind == "array")       type_name = "ARRAY";
            else if (kind == "map")    type_name = "MAP";
            else if (kind == "struct") type_name = "STRUCT";
            else
                throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Unexpected complex Delta type `{}`", kind);
            type_text = kind;

            /// Wrap so the read path's `getFieldType(parsed, "type")` sees the descriptor under `type`.
            Poco::JSON::Object::Ptr wrapper = new Poco::JSON::Object;
            wrapper->set("type", descriptor);
            type_json = wrapper->stringify();
        }

        column->set("type_name", type_name);
        column->set("type_text", type_text);
        column->set("type_json", type_json);
        column->set("type_precision", precision);
        column->set("type_scale", scale);
        columns->add(column);
    }
    return columns;
}

Poco::JSON::Object::Ptr buildUnityCreateTableBody(
    const String & catalog_name,
    const String & schema_name,
    const String & table_name,
    const String & storage_location,
    Poco::JSON::Array::Ptr columns)
{
    Poco::JSON::Object::Ptr body = new Poco::JSON::Object;
    body->set("name", table_name);
    body->set("catalog_name", catalog_name);
    body->set("schema_name", schema_name);
    body->set("table_type", "EXTERNAL");
    body->set("data_source_format", "DELTA");
    body->set("storage_location", storage_location);
    body->set("columns", columns);
    body->set("properties", Poco::JSON::Object::Ptr(new Poco::JSON::Object));
    return body;
}

/// The `table_type` values of tables whose data lives outside the catalog's own storage, so their
/// log may be committed directly. Everything else (`MANAGED`, shallow clones, foreign tables, views,
/// an absent or unknown value) is refused: a direct commit is safe only when it is known to be.
static const std::unordered_set<std::string> DIRECTLY_WRITABLE_TABLE_TYPES = {"EXTERNAL"};

void checkUnityDirectCommitIsAllowed(const Poco::JSON::Object::Ptr & table_json, const String & full_table_name, const DB::UUID & table_uuid)
{
    String table_id;
    if (table_json && table_json->has("table_id") && !table_json->isNull("table_id"))
        table_id = table_json->getValue<String>("table_id");

    DB::UUID current_uuid = DB::UUIDHelpers::Nil;
    if (table_uuid == DB::UUIDHelpers::Nil || !DB::tryParse(current_uuid, table_id) || current_uuid != table_uuid)
        throw DB::Exception(
            DB::ErrorCodes::TABLE_UUID_MISMATCH,
            "INSERT into Unity Catalog table `{}` is refused: the catalog now reports table_id '{}', but the table was resolved as '{}'",
            full_table_name, table_id, table_uuid);

    String table_type;
    if (table_json && table_json->has("table_type") && !table_json->isNull("table_type"))
        table_type = table_json->getValue<String>("table_type");

    if (!DIRECTLY_WRITABLE_TABLE_TYPES.contains(table_type))
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "INSERT into Unity Catalog table `{}` with table_type '{}' is not supported, only external tables can be written",
            full_table_name, table_type);
}

String encodeUnityFullName(const String & full_name)
{
    String encoded;
    Poco::URI::encode(full_name, "/?#", encoded);
    return encoded;
}

bool hasValueAndItsNotNone(const std::string & value, const Poco::JSON::Object::Ptr & object)
{
    return object->has(value) && !object->isNull(value) && !object->get(value).isEmpty();
}

std::optional<DB::StorageCredentials> parseUnityStorageCredentials(const Poco::JSON::Object::Ptr & response, StorageType storage_type)
{
    const auto expires_at = tryGetExpirationTime(*response, "expiration_time");

    if (storage_type == StorageType::S3 && hasValueAndItsNotNone("aws_temp_credentials", response))
    {
        const auto credentials = response->getObject("aws_temp_credentials");
        return DB::StorageCredentials{
            .value = DB::AWSKeys{
                .access_key_id = credentials->get("access_key_id").extract<String>(),
                .secret_access_key = DB::SecretString(credentials->get("secret_access_key").extract<String>()),
                .session_token = DB::SecretString(credentials->get("session_token").extract<String>())},
            .expires_at = expires_at};
    }

    if (storage_type == StorageType::Azure && hasValueAndItsNotNone("azure_user_delegation_sas", response))
    {
        const auto credentials = response->getObject("azure_user_delegation_sas");
        return DB::StorageCredentials{
            .value = DB::AzureSASToken{DB::SecretString(credentials->get("sas_token").extract<String>())}, .expires_at = expires_at};
    }

    return std::nullopt;
}

String getUnityTableID(const DB::StorageID & storage_id)
{
    if (storage_id.uuid == DB::UUIDHelpers::Nil)
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS, "Cannot request Unity credentials for `{}`: the table has no UUID", storage_id.getNameForLogs());
    return DB::toString(storage_id.uuid);
}

DB::StorageCredentialsProviderPtr createUnityWriteCredentialsProvider(DB::CredentialsSourcePtr source, const DB::StorageID & storage_id)
{
    auto credentials = source->fetch();
    if (!credentials || isEmpty(*credentials))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "The catalog did not vend storage credentials for writing into table {}",
            storage_id.getNameForLogs());
    return std::make_shared<DB::StorageCredentialsProvider>(std::move(*credentials), std::move(source));
}

bool isUnityDeltaTable(const Poco::JSON::Object::Ptr & table_json)
{
    const bool has_securable_kind = hasValueAndItsNotNone("securable_kind", table_json);
    const bool has_data_source_format = hasValueAndItsNotNone("data_source_format", table_json);

    if (has_securable_kind && !UNITY_DELTA_SECURABLE_KINDS.contains(table_json->get("securable_kind").extract<String>()))
        return false;

    if (has_data_source_format && table_json->get("data_source_format").extract<String>() != UNITY_DELTA_DATA_SOURCE_FORMAT)
        return false;

    return has_securable_kind || has_data_source_format;
}

bool isUnitySchemaOfCatalog(const Poco::JSON::Object::Ptr & schema_info, const String & catalog_name)
{
    return hasValueAndItsNotNone("catalog_name", schema_info)
        && Poco::icompare(schema_info->get("catalog_name").extract<String>(), catalog_name) == 0;
}

void checkUnityPageTokenIsNew(std::unordered_set<String> & seen_tokens, const String & token, const String & listing)
{
    if (!seen_tokens.insert(token).second)
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Unity catalog returned `next_page_token` `{}` twice while listing {}", token, listing);
}

}

#endif
