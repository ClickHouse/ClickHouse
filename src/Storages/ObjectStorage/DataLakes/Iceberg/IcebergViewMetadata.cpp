#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergViewMetadata.h>

#include <limits>
#include <unordered_set>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <DataTypes/NestedUtils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

namespace
{

/// Fields of the view spec that table metadata does not have.
constexpr const char * k_view_uuid = "view-uuid";
constexpr const char * k_current_version_id = "current-version-id";
constexpr const char * k_versions = "versions";
constexpr const char * k_version_id = "version-id";
constexpr const char * k_version_log = "version-log";
constexpr const char * k_representations = "representations";
constexpr const char * k_default_catalog = "default-catalog";
constexpr const char * k_default_namespace = "default-namespace";
constexpr const char * k_sql = "sql";
constexpr const char * k_dialect = "dialect";

template <typename... Args>
[[noreturn]] void throwViolation(FormatStringHelper<Args...> format, Args &&... args)
{
    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, std::move(format), std::forward<Args>(args)...);
}

String toLowerASCII(std::string_view s)
{
    String result(s);
    for (auto & c : result)
        c = toLowerIfAlphaASCII(c);
    return result;
}

bool hasValue(const Poco::JSON::Object & object, const char * key)
{
    return object.has(key) && !object.isNull(key);
}

Poco::Dynamic::Var getRequired(const Poco::JSON::Object & object, const char * key, std::string_view where)
{
    if (!hasValue(object, key))
        throwViolation("Iceberg view metadata: '{}' is missing in {}", key, where);
    return object.get(key);
}

template <typename T>
T getInteger(const Poco::JSON::Object & object, const char * key, std::string_view where)
{
    const auto value = getRequired(object, key, where);
    if (!value.isInteger())
        throwViolation("Iceberg view metadata: '{}' in {} must be an integer, but is '{}'", key, where, value.toString());

    /// Poco keeps an integer that does not fit Int64 as UInt64.
    Int64 result = 0;
    if (value.isSigned())
    {
        result = value.convert<Int64>();
    }
    else
    {
        const auto unsigned_value = value.convert<UInt64>();
        if (unsigned_value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            throwViolation("Iceberg view metadata: '{}' in {} is out of range: {}", key, where, unsigned_value);
        result = static_cast<Int64>(unsigned_value);
    }

    if (result < std::numeric_limits<T>::min() || result > std::numeric_limits<T>::max())
        throwViolation("Iceberg view metadata: '{}' in {} is out of range: {}", key, where, result);
    return static_cast<T>(result);
}

String getString(const Poco::JSON::Object & object, const char * key, std::string_view where)
{
    const auto value = getRequired(object, key, where);
    if (!value.isString())
        throwViolation("Iceberg view metadata: '{}' in {} must be a string, but is '{}'", key, where, value.toString());
    return value.extract<String>();
}

Poco::JSON::Array::Ptr getArray(const Poco::JSON::Object & object, const char * key, std::string_view where)
{
    getRequired(object, key, where);
    if (!object.isArray(key))
        throwViolation("Iceberg view metadata: '{}' in {} must be an array", key, where);
    return object.getArray(key);
}

Poco::JSON::Object::Ptr getArrayObject(const Poco::JSON::Array & array, size_t i, const char * key, std::string_view where)
{
    auto element = array.getObject(static_cast<UInt32>(i));
    if (!element)
        throwViolation("Iceberg view metadata: element {} of '{}' in {} must be an object", i, key, where);
    return element;
}

/// A JSON object whose values are all strings. With `required`, it must be present; otherwise a missing or null one is empty.
std::map<String, String> getStringMap(const Poco::JSON::Object & object, const char * key, std::string_view where, bool required)
{
    std::map<String, String> result;
    if (!required && !hasValue(object, key))
        return result;
    getRequired(object, key, where);
    if (!object.isObject(key))
        throwViolation("Iceberg view metadata: '{}' in {} must be an object", key, where);
    const auto map = object.getObject(key);
    for (const auto & [name, value] : *map)
    {
        if (!value.isString())
            throwViolation("Iceberg view metadata: '{}.{}' in {} must be a string, but is '{}'", key, name, where, value.toString());
        result.emplace(name, value.extract<String>());
    }
    return result;
}

/// The checks of a view schema beyond those of `IcebergSchemaProcessor::findSchemaViolation`, which must have passed:
/// unique field ids and full names, and no required field of type `unknown`.
class ViewSchemaChecker
{
public:
    explicit ViewSchemaChecker(Int32 schema_id_) : schema_id(schema_id_) {}

    void checkStruct(const Poco::JSON::Object & holder, const String & path)
    {
        const auto fields = holder.getArray(f_fields);
        for (UInt32 i = 0; i != fields->size(); ++i)
        {
            const auto field = fields->getObject(i);
            checkField(
                field->get(f_type),
                field->getValue<Int64>(f_id),
                field->getValue<bool>(f_required),
                Nested::concatenateName(path, field->getValue<String>(f_name)));
        }
    }

private:
    void checkField(const Poco::Dynamic::Var & type, Int64 id, bool required, const String & path)
    {
        checkStackSize();
        if (!ids.insert(id).second)
            throwViolation("Iceberg view metadata: schema {} has more than one field with id {}", schema_id, id);
        if (!names.insert(path).second)
            throwViolation("Iceberg view metadata: schema {} has more than one field named '{}'", schema_id, path);

        if (type.type() != typeid(Poco::JSON::Object::Ptr))
        {
            if (required && type.isString() && type.extract<String>() == f_unknown)
                throwViolation("Iceberg view metadata: field '{}' of schema {} has the type 'unknown', so it must be optional", path, schema_id);
            return;
        }

        const auto & object = *type.extract<Poco::JSON::Object::Ptr>();
        const auto kind = object.getValue<String>(f_type);
        if (kind == f_struct)
        {
            checkStruct(object, path);
        }
        else if (kind == f_list)
        {
            checkField(object.get(f_element), object.getValue<Int64>(f_element_id), object.getValue<bool>(f_element_required),
                Nested::concatenateName(path, "element"));
        }
        else if (kind == f_map)
        {
            checkField(object.get(f_key), object.getValue<Int64>(f_key_id), true, Nested::concatenateName(path, "key"));
            checkField(object.get(f_value), object.getValue<Int64>(f_value_id), object.getValue<bool>(f_value_required),
                Nested::concatenateName(path, "value"));
        }
    }

    const Int32 schema_id;
    std::unordered_set<Int64> ids;
    std::unordered_set<String> names;
};

Poco::JSON::Object::Ptr parseSchema(const Poco::JSON::Object::Ptr & schema, std::unordered_set<Int32> & schema_ids)
{
    const auto schema_id = getInteger<Int32>(*schema, f_schema_id, "a view schema");
    if (!schema_ids.insert(schema_id).second)
        throwViolation("Iceberg view metadata: duplicate schema id {}", schema_id);
    /// `findSchemaViolation` accepts a schema without fields.
    if (!schema->isArray(f_fields))
        throwViolation("Iceberg view metadata: schema {} is invalid: it has no '{}'", schema_id, f_fields);
    if (auto violation = IcebergSchemaProcessor::findSchemaViolation(*schema, /*is_table_schema=*/ true))
        throwViolation("Iceberg view metadata: schema {} is invalid: {}", schema_id, *violation);
    ViewSchemaChecker(schema_id).checkStruct(*schema, "");
    return schema;
}

ViewRepresentation parseRepresentation(const Poco::JSON::Object & json, std::string_view where)
{
    const auto type = getString(json, f_type, where);
    if (!equalsCaseInsensitive(type, k_sql))
        return ViewUnknownRepresentation{.type = toLowerASCII(type)};
    return ViewSQLRepresentation{.sql = getString(json, k_sql, where), .dialect = getString(json, k_dialect, where)};
}

ViewVersion parseVersion(const Poco::JSON::Object & json)
{
    ViewVersion version;
    version.version_id = getInteger<Int32>(json, k_version_id, "a view version");
    const auto where = fmt::format("view version {}", version.version_id);
    version.schema_id = getInteger<Int32>(json, f_schema_id, where);
    version.timestamp_ms = getInteger<Int64>(json, f_timestamp_ms, where);
    version.summary = getStringMap(json, f_summary, where, /*required=*/ true);

    const auto representations = getArray(json, k_representations, where);
    std::unordered_set<String> dialects;
    for (size_t i = 0; i != representations->size(); ++i)
    {
        auto representation = parseRepresentation(*getArrayObject(*representations, i, k_representations, where), where);
        if (const auto * sql = std::get_if<ViewSQLRepresentation>(&representation))
            if (!dialects.insert(toLowerASCII(sql->dialect)).second)
                throwViolation("Iceberg view metadata: {} has more than one SQL representation in dialect '{}'", where, sql->dialect);
        version.representations.push_back(std::move(representation));
    }

    if (hasValue(json, k_default_catalog))
        version.default_catalog = getString(json, k_default_catalog, where);

    const auto default_namespace = getArray(json, k_default_namespace, where);
    for (size_t i = 0; i != default_namespace->size(); ++i)
    {
        const auto level = default_namespace->get(static_cast<UInt32>(i));
        if (!level.isString())
            throwViolation("Iceberg view metadata: '{}' in {} must be an array of strings", k_default_namespace, where);
        auto name = level.extract<String>();
        if (name.contains('\0'))
            throwViolation("Iceberg view metadata: '{}' in {} contains a NUL character", k_default_namespace, where);
        version.default_namespace.push_back(std::move(name));
    }
    return version;
}

}

std::vector<String> ViewVersion::getSQLDialects() const
{
    std::vector<String> result;
    for (const auto & representation : representations)
        if (const auto * sql = std::get_if<ViewSQLRepresentation>(&representation))
            result.push_back(sql->dialect);
    return result;
}

const ViewSQLRepresentation * ViewVersion::findSQLRepresentation(const std::vector<String> & dialects) const
{
    for (const auto & dialect : dialects)
        for (const auto & representation : representations)
            if (const auto * sql = std::get_if<ViewSQLRepresentation>(&representation); sql && equalsCaseInsensitive(sql->dialect, dialect))
                return sql;
    return nullptr;
}

ViewMetadata ViewMetadata::parse(const Poco::JSON::Object::Ptr & json)
{
    if (!json)
        throwViolation("Iceberg view metadata must be a JSON object");
    constexpr std::string_view where = "the view metadata";

    ViewMetadata metadata;
    metadata.format_version = getInteger<Int32>(*json, f_format_version, where);
    if (metadata.format_version != SUPPORTED_FORMAT_VERSION)
        throwViolation("Iceberg view metadata: unsupported view format version {}, only {} is supported", metadata.format_version, SUPPORTED_FORMAT_VERSION);
    metadata.view_uuid = getString(*json, k_view_uuid, where);
    metadata.location = getString(*json, f_location, where);
    metadata.current_version_id = getInteger<Int32>(*json, k_current_version_id, where);

    const auto schemas = getArray(*json, f_schemas, where);
    std::unordered_set<Int32> schema_ids;
    for (size_t i = 0; i != schemas->size(); ++i)
        metadata.schemas.push_back(parseSchema(getArrayObject(*schemas, i, f_schemas, where), schema_ids));

    const auto versions = getArray(*json, k_versions, where);
    std::unordered_set<Int32> version_ids;
    for (size_t i = 0; i != versions->size(); ++i)
    {
        auto version = parseVersion(*getArrayObject(*versions, i, k_versions, where));
        if (!version_ids.insert(version.version_id).second)
            throwViolation("Iceberg view metadata: duplicate version id {}", version.version_id);
        metadata.versions.push_back(std::move(version));
    }

    const auto version_log = getArray(*json, k_version_log, where);
    for (size_t i = 0; i != version_log->size(); ++i)
    {
        const auto entry = getArrayObject(*version_log, i, k_version_log, where);
        metadata.version_log.push_back(ViewHistoryEntry{
            .timestamp_ms = getInteger<Int64>(*entry, f_timestamp_ms, "a view history entry"),
            .version_id = getInteger<Int32>(*entry, k_version_id, "a view history entry")});
    }

    metadata.properties = getStringMap(*json, f_properties, where, /*required=*/ false);

    /// A view without these cannot be described or queried, so report it at once rather than at first use.
    if (!version_ids.contains(metadata.current_version_id))
        throwViolation("Iceberg view metadata: current version {} is not among the versions", metadata.current_version_id);
    for (const auto & version : metadata.versions)
        if (!schema_ids.contains(version.schema_id))
            throwViolation("Iceberg view metadata: schema {} of view version {} is not among the schemas", version.schema_id, version.version_id);

    return metadata;
}

ViewMetadata ViewMetadata::parse(std::string_view json)
{
    Poco::JSON::Parser parser;
    const auto result = parser.parse(String(json));
    if (result.type() != typeid(Poco::JSON::Object::Ptr))
        throwViolation("Iceberg view metadata must be a JSON object");
    return parse(result.extract<Poco::JSON::Object::Ptr>());
}

const ViewVersion & ViewMetadata::getCurrentVersion() const
{
    return getVersion(current_version_id);
}

const ViewVersion & ViewMetadata::getVersion(Int32 version_id) const
{
    for (const auto & version : versions)
        if (version.version_id == version_id)
            return version;
    throwViolation("Iceberg view metadata: version {} is not found", version_id);
}

Poco::JSON::Object::Ptr ViewMetadata::getSchema(Int32 schema_id) const
{
    for (const auto & schema : schemas)
        if (schema->getValue<Int32>(f_schema_id) == schema_id)
            return schema;
    throwViolation("Iceberg view metadata: schema {} is not found", schema_id);
}

NamesAndTypesList ViewMetadata::getClickHouseSchema(Int32 schema_id, bool allow_geo_types, const String & timezone_for_timestamptz) const
{
    IcebergSchemaProcessor schema_processor(allow_geo_types, timezone_for_timestamptz);
    schema_processor.addIcebergTableSchema(getSchema(schema_id));
    return *schema_processor.getClickHouseTableSchemaById(schema_id);
}

}

#endif
