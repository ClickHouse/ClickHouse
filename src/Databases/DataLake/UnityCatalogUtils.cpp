#include <Databases/DataLake/UnityCatalogUtils.h>

#if USE_PARQUET

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaSchemaJSON.h>
#include <Poco/String.h>
#include <fmt/format.h>
#include <algorithm>
#include <array>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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

bool hasValueAndItsNotNone(const std::string & value, const Poco::JSON::Object::Ptr & object)
{
    return object->has(value) && !object->isNull(value) && !object->get(value).isEmpty();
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

/// Delta table features that make the catalog the source of truth for the latest commits.
/// Unity reports enabled table features as `delta.feature.<name>` table properties.
static constexpr std::array DELTA_CATALOG_MANAGED_FEATURE_PROPERTIES
    = {"delta.feature.catalogManaged", "delta.feature.catalogOwned-preview"};

bool isUnityDeltaCatalogManagedTable(const Poco::JSON::Object::Ptr & table_json)
{
    if (!table_json->has("properties") || table_json->isNull("properties"))
        return false;
    const auto properties = table_json->getObject("properties");
    if (!properties)
        return false;
    for (const auto * property : DELTA_CATALOG_MANAGED_FEATURE_PROPERTIES)
        if (properties->has(property) && !properties->isNull(property))
            return true;
    return false;
}

std::string getUnityDeltaTableRoute(const std::string & catalog_name, const std::string & schema_name, const std::string & table_name)
{
    return fmt::format("delta/v1/catalogs/{}/schemas/{}/tables/{}", catalog_name, schema_name, table_name);
}

namespace
{

/// The Delta protocol names a staged commit `{version as 20 digits}.{uuid}.json`. The name comes from the catalog and
/// becomes a path under `_delta_log/_staged_commits`, so anything else, such as a name with `/` or `..`, is refused.
bool isStagedCommitFileName(std::string_view file_name, UInt64 version)
{
    const std::string prefix = fmt::format("{:020}.", version);
    constexpr std::string_view suffix = ".json";
    constexpr size_t uuid_length = 36;
    if (file_name.size() != prefix.size() + uuid_length + suffix.size()
        || !file_name.starts_with(prefix) || !file_name.ends_with(suffix))
        return false;
    const auto uuid = file_name.substr(prefix.size(), uuid_length);
    for (size_t i = 0; i < uuid.size(); ++i)
    {
        const bool is_dash_position = i == 8 || i == 13 || i == 18 || i == 23;
        if (is_dash_position ? uuid[i] != '-' : !isHexDigit(uuid[i]))
            return false;
    }
    return true;
}

}

DeltaCatalogCommits parseDeltaCatalogCommits(const Poco::JSON::Object::Ptr & object, const std::string & full_table_name)
{
    if (!hasValueAndItsNotNone("latest-table-version", object))
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Unity catalog did not return `latest-table-version` for catalog-managed Delta table `{}`", full_table_name);

    DeltaCatalogCommits result;
    const auto latest_table_version = object->getValue<Int64>("latest-table-version");
    if (latest_table_version < 0)
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Unity catalog returned a negative `latest-table-version` {} for Delta table `{}`", latest_table_version, full_table_name);
    result.max_catalog_version = static_cast<UInt64>(latest_table_version);

    if (hasValueAndItsNotNone("commits", object))
    {
        const auto commits = object->getArray("commits");
        result.commits.reserve(commits->size());
        for (size_t i = 0; i < commits->size(); ++i)
        {
            const auto commit = commits->getObject(static_cast<unsigned>(i));
            DeltaCatalogCommit & entry = result.commits.emplace_back();
            entry.version = commit->getValue<UInt64>("version");
            entry.file_name = commit->getValue<String>("file-name");
            if (!isStagedCommitFileName(entry.file_name, entry.version))
                throw DB::Exception(
                    DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                    "Unity catalog returned an invalid file name `{}` for commit {} of Delta table `{}`",
                    entry.file_name, entry.version, full_table_name);
            entry.file_size = commit->getValue<UInt64>("file-size");
            entry.file_modification_timestamp = commit->getValue<Int64>("file-modification-timestamp");
        }
    }

    /// The server returns commits newest first; delta-kernel expects the log tail in ascending order.
    std::sort(
        result.commits.begin(), result.commits.end(),
        [](const DeltaCatalogCommit & lhs, const DeltaCatalogCommit & rhs) { return lhs.version < rhs.version; });

    for (size_t i = 1; i < result.commits.size(); ++i)
        if (result.commits[i].version != result.commits[i - 1].version + 1)
            throw DB::Exception(
                DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
                "Unity catalog returned non-contiguous commits {} and {} for Delta table `{}`",
                result.commits[i - 1].version, result.commits[i].version, full_table_name);

    if (!result.commits.empty() && result.commits.back().version > result.max_catalog_version)
        throw DB::Exception(
            DB::ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Unity catalog returned commit {} newer than `latest-table-version` {} for Delta table `{}`",
            result.commits.back().version, result.max_catalog_version, full_table_name);

    return result;
}

}

#endif
