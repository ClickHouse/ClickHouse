#include <Storages/ObjectStorage/DataLakes/Iceberg/AddFilesExecute.h>

#include "config.h"

#if USE_AVRO && USE_PARQUET

#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DataLake/Common.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExecuteCommandArgs.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/RemoveOrphanFilesExecute.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/UTF8Helpers.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/String.h>

#include <Processors/Formats/Impl/Parquet/FooterMetadata.h>
#include <Common/FieldVisitorToString.h>

#include <base/arithmeticOverflow.h>

#include <charconv>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int LIMIT_EXCEEDED;
extern const int LOGICAL_ERROR;
extern const int METADATA_MISMATCH;
extern const int NOT_IMPLEMENTED;
extern const int SUPPORT_IS_DISABLED;
extern const int TOO_DEEP_RECURSION;
}

namespace FailPoints
{
extern const char iceberg_add_files_lose_metadata_commit_request[];
extern const char iceberg_add_files_lose_metadata_commit_response[];
}

namespace Setting
{
extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace DataLakeStorageSetting
{
extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace Iceberg
{

namespace
{

/// Find the partition spec / schema object by id inside a metadata JSON document.
Poco::JSON::Object::Ptr lookupPartitionSpec(const Poco::JSON::Object::Ptr & metadata, Int64 spec_id)
{
    auto specs = metadata->getArray(Iceberg::f_partition_specs);
    for (const auto & spec_var : *specs)
    {
        const auto & spec = spec_var.extract<Poco::JSON::Object::Ptr>();
        if (spec->getValue<Int64>(Iceberg::f_spec_id) == spec_id)
            return spec;
    }
    throw Exception(ErrorCodes::METADATA_MISMATCH, "Partition spec with id {} not found in table metadata", spec_id);
}

Poco::JSON::Object::Ptr lookupSchema(const Poco::JSON::Object::Ptr & metadata, Int64 schema_id)
{
    auto schemas = metadata->getArray(Iceberg::f_schemas);
    for (const auto & schema_var : *schemas)
    {
        const auto & schema = schema_var.extract<Poco::JSON::Object::Ptr>();
        if (schema->getValue<Int64>(Iceberg::f_schema_id) == schema_id)
            return schema;
    }
    throw Exception(ErrorCodes::METADATA_MISMATCH, "Schema with id {} not found in table metadata", schema_id);
}

/// Metadata of format version 1 may carry only the legacy `schema` and `partition-spec`, which the readers accept.
/// Give it the modern `schemas`, `current-schema-id`, `partition-specs` and `default-spec-id` (and `last-partition-id`),
/// which the rest of this command and the snapshot writer work with; the snapshot writer rewrites the legacy
/// fields from them on commit, so the two stay consistent. The metadata is a private copy of the cached object.
void upgradeLegacyMetadata(Poco::JSON::Object::Ptr metadata)
{
    const bool has_modern_schemas = metadata->has(Iceberg::f_schemas) && metadata->has(Iceberg::f_current_schema_id);
    const bool has_modern_specs = metadata->has(Iceberg::f_partition_specs) && metadata->has(Iceberg::f_default_spec_id);
    if (has_modern_schemas && has_modern_specs)
        return;

    if (!has_modern_schemas)
    {
        if (!metadata->has(Iceberg::f_schema))
            throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "add_files: the table metadata has neither `schemas` nor the legacy `schema`");
        Poco::JSON::Object::Ptr schema = deepCopy(metadata->getObject(Iceberg::f_schema));
        if (!schema->has(Iceberg::f_schema_id))
            schema->set(Iceberg::f_schema_id, Int64(0));
        Poco::JSON::Array::Ptr schemas = new Poco::JSON::Array;
        schemas->add(schema);
        metadata->set(Iceberg::f_current_schema_id, schema->getValue<Int64>(Iceberg::f_schema_id));
        metadata->set(Iceberg::f_schemas, schemas);
    }

    if (!has_modern_specs)
    {
        /// A table without a `partition-spec` is unpartitioned.
        Poco::JSON::Array::Ptr fields = new Poco::JSON::Array;
        if (metadata->has(Iceberg::f_partition_spec))
        {
            const auto legacy_fields = metadata->getArray(Iceberg::f_partition_spec);
            for (UInt32 i = 0; i < legacy_fields->size(); ++i)
                fields->add(deepCopy(legacy_fields->getObject(i)));
        }

        /// The legacy fields may lack `field-id`: the specification assigns them from 1000 on.
        Int64 last_partition_id = 999;
        for (UInt32 i = 0; i < fields->size(); ++i)
        {
            auto field = fields->getObject(i);
            if (!field->has(Iceberg::f_field_id))
                field->set(Iceberg::f_field_id, Int64(1000 + i));
            last_partition_id = std::max(last_partition_id, field->getValue<Int64>(Iceberg::f_field_id));
        }

        Poco::JSON::Object::Ptr spec = new Poco::JSON::Object;
        spec->set(Iceberg::f_spec_id, Int64(0));
        spec->set(Iceberg::f_fields, fields);
        Poco::JSON::Array::Ptr specs = new Poco::JSON::Array;
        specs->add(spec);
        metadata->set(Iceberg::f_partition_specs, specs);
        metadata->set(Iceberg::f_default_spec_id, Int64(0));
        if (!metadata->has(Iceberg::f_last_partition_id))
            metadata->set(Iceberg::f_last_partition_id, last_partition_id);
    }
}

/// Byte offsets of the first `limit` UTF-8 code points of `value`, or the whole size if it has fewer.
/// Returns nullopt if the prefix is not valid UTF-8: the bound is then dropped rather than cut in the middle of a character.
std::optional<size_t> utf8PrefixLength(const String & value, size_t limit)
{
    size_t pos = 0;
    for (size_t count = 0; count < limit && pos < value.size(); ++count)
    {
        const auto lead = static_cast<unsigned char>(value[pos]);
        size_t length = lead < 0x80 ? 1 : (lead >> 5) == 0x6 ? 2 : (lead >> 4) == 0xE ? 3 : (lead >> 3) == 0x1E ? 4 : 0;
        if (length == 0 || pos + length > value.size())
            return std::nullopt;
        for (size_t i = 1; i < length; ++i)
            if ((static_cast<unsigned char>(value[pos + i]) & 0xC0) != 0x80)
                return std::nullopt;
        pos += length;
    }
    return pos;
}

/// Apply the metrics mode `truncate(N)` to the string bounds of a manifest entry, as the Iceberg specification says:
/// the lower bound is its first N code points, and the upper bound is the first N code points with the last one
/// incremented, so that it still is not less than any value of the file. A bound that cannot be truncated this
/// way (invalid UTF-8, or an upper bound made only of the maximal code point) is dropped.
std::optional<String> truncateStringBound(const String & value, size_t limit, bool is_upper)
{
    const auto prefix = utf8PrefixLength(value, limit);
    if (!prefix)
        return std::nullopt;
    if (*prefix == value.size())
        return value;

    String result = value.substr(0, *prefix);
    if (!is_upper)
        return result;

    while (!result.empty())
    {
        /// Find the start of the last code point.
        size_t start = result.size() - 1;
        while (start > 0 && (static_cast<unsigned char>(result[start]) & 0xC0) == 0x80)
            --start;

        const auto lead = static_cast<unsigned char>(result[start]);
        const size_t length = result.size() - start;
        UInt32 code_point = length == 1 ? lead : length == 2 ? lead & 0x1F : length == 3 ? lead & 0x0F : lead & 0x07;
        for (size_t i = 1; i < length; ++i)
            code_point = (code_point << 6) | (static_cast<unsigned char>(result[start + i]) & 0x3F);

        if (code_point == 0x10FFFF)
        {
            result.resize(start);
            continue;
        }
        ++code_point;
        if (code_point == 0xD800)
            code_point = 0xE000; /// Surrogates are not valid code points.

        result.resize(start);
        if (code_point < 0x80)
            result += static_cast<char>(code_point);
        else if (code_point < 0x800)
        {
            result += static_cast<char>(0xC0 | (code_point >> 6));
            result += static_cast<char>(0x80 | (code_point & 0x3F));
        }
        else if (code_point < 0x10000)
        {
            result += static_cast<char>(0xE0 | (code_point >> 12));
            result += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
            result += static_cast<char>(0x80 | (code_point & 0x3F));
        }
        else
        {
            result += static_cast<char>(0xF0 | (code_point >> 18));
            result += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
            result += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
            result += static_cast<char>(0x80 | (code_point & 0x3F));
        }
        return result;
    }
    return std::nullopt;
}

/// Walk a schema's fields array and return field-id -> raw Iceberg type string
/// (e.g. "date", "timestamptz") for every leaf field, including nested struct members.
std::unordered_map<Int64, String> collectIcebergTypesByFieldId(Poco::JSON::Array::Ptr schema_fields)
{
    std::unordered_map<Int64, String> result;

    std::function<void(Poco::JSON::Object::Ptr)> collect_types;
    collect_types = [&](Poco::JSON::Object::Ptr field)
    {
        Int64 id = field->getValue<Int64>(Iceberg::f_id);
        auto type_var = field->get(Iceberg::f_type);
        if (type_var.isString())
        {
            result[id] = type_var.extract<String>();
        }
        else
        {
            /// A JSON object, which `Poco::Dynamic::Var::isStruct` does not report as a struct.
            const auto & type_obj = type_var.extract<Poco::JSON::Object::Ptr>();
            if (type_obj->getValue<String>(Iceberg::f_type) == "struct")
            {
                for (const auto & nested : *type_obj->getArray(Iceberg::f_fields))
                    collect_types(nested.extract<Poco::JSON::Object::Ptr>());
            }
        }
    };
    for (const auto & field_var : *schema_fields)
        collect_types(field_var.extract<Poco::JSON::Object::Ptr>());

    return result;
}

/// Returns the manifest-list path of the current snapshot, or empty string if there is no current snapshot.
/// Throws if the current snapshot lists its manifests in `manifests` instead of a manifest list: the commit of `add_files`
/// cannot carry them over, and the files that they register would be missed by the check for duplicates.
String getCurrentManifestListPath(const Poco::JSON::Object::Ptr & metadata)
{
    if (!metadata->has(Iceberg::f_current_snapshot_id) || metadata->isNull(Iceberg::f_current_snapshot_id))
        return {};

    Int64 current_snapshot_id = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);
    if (current_snapshot_id < 0)
        return {};

    for (const auto & snapshot_var : *metadata->getArray(Iceberg::f_snapshots))
    {
        const auto & snapshot = snapshot_var.extract<Poco::JSON::Object::Ptr>();
        if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == current_snapshot_id)
            return getManifestListPathForWrite(snapshot);
    }
    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "The current snapshot {} of the table is not in its list of snapshots", current_snapshot_id);
}

ExecuteCommandArgs makeSchema()
{
    ExecuteCommandArgs schema("add_files");
    schema.addPositional("paths");
    schema.addNamed("check_duplicate_files", Field::Types::UInt64);
    schema.addNamed("allow_missing_columns", Field::Types::UInt64);
    schema.addDefault("check_duplicate_files", Field(UInt64(1)));
    schema.addDefault("allow_missing_columns", Field(UInt64(0)));
    return schema;
}

std::vector<String> parsePathsArgument(const Field & field)
{
    std::vector<String> paths;
    if (field.getType() == Field::Types::String)
    {
        paths.push_back(field.safeGet<String>());
    }
    else if (field.getType() == Field::Types::Array)
    {
        for (const auto & item : field.safeGet<Array>())
            paths.push_back(item.safeGet<String>());
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files expects 'paths' to be a String or an Array of Strings, got {}", field.getTypeName());
    }
    if (paths.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files expects at least one path");
    return paths;
}

bool hasHiddenPathComponent(const String & path)
{
    size_t start = 0;
    while (start <= path.size())
    {
        size_t slash = path.find('/', start);
        String component = path.substr(start, slash == String::npos ? String::npos : slash - start);
        if (!component.empty() && component[0] == '.')
            return true;
        if (slash == String::npos)
            break;
        start = slash + 1;
    }
    return false;
}

bool endsWithParquet(const String & path)
{
    return Poco::toLower(path).ends_with(".parquet");
}

/// The files are read and registered through the table's storage and credentials, so only files under
/// the table location may be registered. Otherwise `IcebergPathResolver::resolve` maps an outside path
/// to some key of the table's storage, which lets a user expose objects the table does not own, and the
/// manifest records a path that names a different object than the one ClickHouse read.
void checkPathUnderTableLocation(const String & path, const String & table_location)
{
    if (table_location.empty() || !path.starts_with(table_location) || path.size() <= table_location.size()
        || path[table_location.size()] != '/')
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: path '{}' is not under the table location '{}'; only files under the table location can be registered",
            path, table_location);

    std::string_view rest = std::string_view(path).substr(table_location.size() + 1);
    while (true)
    {
        size_t slash = rest.find('/');
        std::string_view component = rest.substr(0, slash);
        if (component == "." || component == "..")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: path '{}' contains a '{}' component; give the path without relative components", path, component);
        if (slash == std::string_view::npos)
            break;
        rest = rest.substr(slash + 1);
    }
}

/// The Iceberg `truncate[N]` transform of a string keeps the first N code points, as `icebergTruncate` does.
String truncateToCodePoints(const String & value, size_t code_points)
{
    size_t pos = 0;
    for (size_t i = 0; i < code_points && pos < value.size(); ++i)
        pos += UTF8::seqLength(static_cast<UInt8>(value[pos]));
    return value.substr(0, std::min(pos, value.size()));
}

/// The required leaf fields over nested structs. A required field has a value whenever its parent struct has one, so
/// a field whose ancestors are all required (`in_every_row`) has a value in every row, and a file without its column
/// cannot be registered. A required field under an optional struct may be null only where that struct is null.
struct RequiredLeafFields
{
    std::unordered_set<Int64> all;
    std::unordered_set<Int64> in_every_row;
};

RequiredLeafFields collectRequiredLeafFields(Poco::JSON::Array::Ptr schema_fields)
{
    RequiredLeafFields result;
    std::function<void(Poco::JSON::Object::Ptr, bool)> collect;
    collect = [&](Poco::JSON::Object::Ptr field, bool ancestors_required)
    {
        const bool required = field->has(Iceberg::f_required) && field->getValue<bool>(Iceberg::f_required);
        auto type_var = field->get(Iceberg::f_type);
        if (type_var.isString())
        {
            if (!required)
                return;
            const Int64 field_id = field->getValue<Int64>(Iceberg::f_id);
            result.all.insert(field_id);
            if (ancestors_required)
                result.in_every_row.insert(field_id);
            return;
        }
        const auto & type_obj = type_var.extract<Poco::JSON::Object::Ptr>();
        if (type_obj->getValue<String>(Iceberg::f_type) == "struct")
        {
            for (const auto & nested : *type_obj->getArray(Iceberg::f_fields))
                collect(nested.extract<Poco::JSON::Object::Ptr>(), ancestors_required && required);
        }
    };
    for (const auto & field_var : *schema_fields)
        collect(field_var.extract<Poco::JSON::Object::Ptr>(), /* ancestors_required */ true);
    return result;
}

/// Iceberg name mapping (`schema.name-mapping.default`) of a type: lets readers that resolve columns by
/// field id (Spark, Trino, iceberg-java) map the columns of files written without field ids by name.
/// Mirrors `MappingUtil.create` of iceberg-java: structs map their fields, lists map `element`, maps map
/// `key` and `value`.
Poco::JSON::Array::Ptr buildNameMappingOfType(const Poco::Dynamic::Var & type_var)
{
    if (type_var.isString())
        return nullptr;

    const auto & type_obj = type_var.extract<Poco::JSON::Object::Ptr>();
    const String kind = type_obj->getValue<String>(Iceberg::f_type);

    auto make_entry = [](Int64 id, const String & name, const Poco::JSON::Array::Ptr & nested)
    {
        Poco::JSON::Object::Ptr entry = new Poco::JSON::Object;
        entry->set("field-id", id);
        Poco::JSON::Array::Ptr names = new Poco::JSON::Array;
        names->add(name);
        entry->set("names", names);
        if (nested)
            entry->set("fields", nested);
        return entry;
    };

    Poco::JSON::Array::Ptr result = new Poco::JSON::Array;
    if (kind == "struct")
    {
        for (const auto & nested_var : *type_obj->getArray(Iceberg::f_fields))
        {
            const auto & nested = nested_var.extract<Poco::JSON::Object::Ptr>();
            result->add(make_entry(
                nested->getValue<Int64>(Iceberg::f_id), nested->getValue<String>(Iceberg::f_name),
                buildNameMappingOfType(nested->get(Iceberg::f_type))));
        }
    }
    else if (kind == "list")
    {
        result->add(make_entry(
            type_obj->getValue<Int64>(Iceberg::f_element_id), "element", buildNameMappingOfType(type_obj->get(Iceberg::f_element))));
    }
    else if (kind == "map")
    {
        result->add(make_entry(type_obj->getValue<Int64>(Iceberg::f_key_id), "key", buildNameMappingOfType(type_obj->get(Iceberg::f_key))));
        result->add(make_entry(
            type_obj->getValue<Int64>(Iceberg::f_value_id), "value", buildNameMappingOfType(type_obj->get(Iceberg::f_value))));
    }
    else
    {
        return nullptr;
    }
    return result;
}

constexpr auto name_mapping_property = "schema.name-mapping.default";

/// The names under which a reader finds a column that has no field id in the file, per field id of the table: the
/// names that the default name mapping of the table lists for the id, or the current name of the field when the table
/// has no mapping. See https://iceberg.apache.org/spec/#column-projection.
using FieldNamesById = std::unordered_map<Int64, std::vector<String>>;

/// The current name of every field of the schema, at every nesting level.
FieldNamesById collectCurrentFieldNames(const Poco::JSON::Array::Ptr & schema_fields)
{
    FieldNamesById result;
    std::function<void(const Poco::Dynamic::Var &)> collect_type;
    auto collect_fields = [&](const Poco::JSON::Array::Ptr & fields)
    {
        for (const auto & field_var : *fields)
        {
            const auto & field = field_var.extract<Poco::JSON::Object::Ptr>();
            result[field->getValue<Int64>(Iceberg::f_id)].push_back(field->getValue<String>(Iceberg::f_name));
            collect_type(field->get(Iceberg::f_type));
        }
    };
    collect_type = [&](const Poco::Dynamic::Var & type_var)
    {
        if (type_var.isString())
            return;
        const auto & type_obj = type_var.extract<Poco::JSON::Object::Ptr>();
        const String kind = type_obj->getValue<String>(Iceberg::f_type);
        if (kind == "struct")
        {
            collect_fields(type_obj->getArray(Iceberg::f_fields));
        }
        else if (kind == "list")
        {
            collect_type(type_obj->get(Iceberg::f_element));
        }
        else if (kind == "map")
        {
            collect_type(type_obj->get(Iceberg::f_key));
            collect_type(type_obj->get(Iceberg::f_value));
        }
    };
    collect_fields(schema_fields);
    return result;
}

/// The names of the `schema.name-mapping.default` property, per field id. An entry without a field id maps its columns
/// to no field, but its nested entries are read. A name that two entries of one level list is ambiguous to a reader, as
/// it is to the Java implementation, so such a mapping is rejected.
FieldNamesById parseNameMappingNames(const String & name_mapping)
{
    FieldNamesById result;
    std::function<void(const Poco::JSON::Array::Ptr &, const String &)> parse
        = [&](const Poco::JSON::Array::Ptr & entries, const String & parent_path)
    {
        std::unordered_set<String> names_of_level;
        for (const auto & entry_var : *entries)
        {
            if (entry_var.type() != typeid(Poco::JSON::Object::Ptr))
                continue;
            const auto & entry = entry_var.extract<Poco::JSON::Object::Ptr>();
            const bool has_id = entry->has("field-id") && !entry->isNull("field-id");
            const Int64 field_id = has_id ? entry->getValue<Int64>("field-id") : -1;
            String first_name;
            if (entry->has("names") && !entry->isNull("names"))
            {
                for (const auto & name_var : *entry->getArray("names"))
                {
                    const String name = name_var.toString();
                    if (!names_of_level.insert(name).second)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "add_files: the `{}` property of the table lists the name '{}' for more than one field{}, which is "
                            "ambiguous to readers. Fix the property first",
                            name_mapping_property, name, parent_path.empty() ? "" : " of '" + parent_path + "'");
                    if (first_name.empty())
                        first_name = name;
                    if (has_id)
                        result[field_id].push_back(name);
                }
            }
            if (entry->has("fields") && !entry->isNull("fields"))
                parse(entry->getArray("fields"), parent_path.empty() ? first_name : parent_path + "." + first_name);
        }
    };
    Poco::JSON::Parser parser;
    parse(parser.parse(name_mapping).extract<Poco::JSON::Array::Ptr>(), "");
    return result;
}

/// Registered files are written by other tools and usually carry no Iceberg field ids. Without a name
/// mapping, readers that resolve columns by id read them as NULLs or by position. Like `add_files` of
/// iceberg-java, set the default name mapping from the current schema unless the table already has one.
/// An existing mapping is kept as is: keeping it current with schema changes is the job of the schema
/// update (as `UpdateSchema` does in iceberg-java), not of `add_files`.
/// Returns the value of the property if it was set; `metadata` is updated too.
std::optional<String> updateDefaultNameMapping(Poco::JSON::Object::Ptr metadata, const Poco::JSON::Object::Ptr & current_schema)
{
    Poco::JSON::Object::Ptr properties;
    if (metadata->has(Iceberg::f_properties) && !metadata->isNull(Iceberg::f_properties))
        properties = metadata->getObject(Iceberg::f_properties);
    if (!properties)
    {
        properties = new Poco::JSON::Object;
        metadata->set(Iceberg::f_properties, properties);
    }
    if (properties->has(name_mapping_property))
        return std::nullopt;

    Poco::JSON::Object::Ptr schema_as_struct = new Poco::JSON::Object;
    schema_as_struct->set(Iceberg::f_type, "struct");
    schema_as_struct->set(Iceberg::f_fields, current_schema->getArray(Iceberg::f_fields));
    String value = stringifyJSON(buildNameMappingOfType(Poco::Dynamic::Var(schema_as_struct)), /* indent */ 0);
    properties->set(name_mapping_property, value);
    return value;
}

/// Whether every entry of `expected` has an entry of `actual` with the same field id, which lists the same name and, recursively,
/// covers the nested entries. `actual` can have more entries and names, as a mapping keeps the names that a column had.
bool nameMappingCovers(const Poco::JSON::Array::Ptr & actual, const Poco::JSON::Array::Ptr & expected)
{
    if (!expected)
        return true;
    for (const auto & expected_var : *expected)
    {
        const auto & expected_entry = expected_var.extract<Poco::JSON::Object::Ptr>();
        const auto expected_id = expected_entry->getValue<Int64>("field-id");
        const auto expected_name = expected_entry->getArray("names")->getElement<String>(0);
        const auto expected_nested = expected_entry->has("fields") ? expected_entry->getArray("fields") : nullptr;

        bool found = false;
        if (actual)
        {
            for (const auto & actual_var : *actual)
            {
                if (actual_var.type() != typeid(Poco::JSON::Object::Ptr))
                    continue;
                const auto & actual_entry = actual_var.extract<Poco::JSON::Object::Ptr>();
                if (!actual_entry->has("field-id") || actual_entry->isNull("field-id") || actual_entry->getValue<Int64>("field-id") != expected_id)
                    continue;
                const auto names = actual_entry->has("names") && !actual_entry->isNull("names") ? actual_entry->getArray("names") : nullptr;
                if (!names || std::none_of(names->begin(), names->end(), [&](const auto & name) { return name.toString() == expected_name; }))
                    continue;
                const auto actual_nested = actual_entry->has("fields") && !actual_entry->isNull("fields") ? actual_entry->getArray("fields") : nullptr;
                found = nameMappingCovers(actual_nested, expected_nested);
                break;
            }
        }
        if (!found)
            return false;
    }
    return true;
}

/// An existing default name mapping is kept as is, but a file without field ids is read through it: a reader that resolves the
/// columns by id finds none of the columns whose current name the mapping does not list for their id, and fails.
void checkNameMappingResolvesSchema(const String & name_mapping, const Poco::JSON::Object::Ptr & current_schema, const String & registration_path)
{
    Poco::JSON::Object::Ptr schema_as_struct = new Poco::JSON::Object;
    schema_as_struct->set(Iceberg::f_type, "struct");
    schema_as_struct->set(Iceberg::f_fields, current_schema->getArray(Iceberg::f_fields));

    Poco::JSON::Parser parser;
    const auto parsed = parser.parse(name_mapping);
    const auto & actual = parsed.extract<Poco::JSON::Array::Ptr>();
    if (!nameMappingCovers(actual, buildNameMappingOfType(Poco::Dynamic::Var(schema_as_struct))))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: file {} has columns without parquet field ids, but the `{}` property of the table does not list the current "
            "name of every column for its field id, so other readers could not find the columns of the file. Update the property or "
            "write the files with field ids",
            registration_path, name_mapping_property);
}

/// Expand trailing-slash paths into concrete *.parquet files below them.
std::vector<String> expandPaths(
    const std::vector<String> & raw_paths,
    const IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    LoggerPtr log)
{
    std::vector<String> result;
    for (const auto & argument : raw_paths)
    {
        /// A path without a scheme that does not start with a slash is relative to the table location.
        String raw = argument;
        if (!raw.starts_with('/') && !raw.contains("://") && !resolver.getTableLocation().empty())
        {
            const String & location = resolver.getTableLocation();
            raw = location.ends_with('/') ? location + raw : location + '/' + raw;
        }
        checkPathUnderTableLocation(raw, resolver.getTableLocation());
        if (!raw.ends_with('/'))
        {
            result.push_back(raw);
            continue;
        }
        const size_t files_before = result.size();
        RelativePathsWithMetadata children;
        const String directory_key = resolver.resolve(IcebergPathFromMetadata::deserialize(raw));
        object_storage->listObjects(directory_key, children, /* max_keys */ 0);
        for (const auto & child : children)
        {
            if (!endsWithParquet(child->relative_path))
                continue;
            /// Hidden files and directories are skipped below the expanded directory only: the table location, its storage
            /// prefix and the directory itself are given, and may have a hidden component, such as `.warehouse`.
            if (!child->relative_path.starts_with(directory_key))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "add_files: the listed object '{}' is not below the expanded directory '{}'", child->relative_path, directory_key);
            if (hasHiddenPathComponent(child->relative_path.substr(directory_key.size())))
                continue;
            /// Listed keys are storage paths; convert to the metadata (location-prefixed) form
            /// that native writes register in manifests.
            String path = resolver.reverseResolve(child->relative_path).serialize();
            checkPathUnderTableLocation(path, resolver.getTableLocation());
            result.push_back(std::move(path));
        }
        /// Registering nothing would commit an empty snapshot; a mistyped directory is the likely cause.
        if (result.size() == files_before)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files: directory '{}' contains no parquet files", argument);
        LOG_DEBUG(log, "add_files: path {} expanded to {} parquet file(s)", raw, result.size() - files_before);
    }
    return result;
}

/// Iceberg `truncate[width]` of an integer: `value - (value mod width)` with the remainder taken as non-negative.
/// The subtraction wraps within the width of the source type, as in iceberg-java, because the truncated value of
/// the smallest integers is below the range of the type.
Int64 truncateInteger(Int64 value, Int64 width, bool is_32bit)
{
    Int64 remainder = value % width;
    if (remainder < 0)
        remainder += width;
    const UInt64 truncated = static_cast<UInt64>(value) - static_cast<UInt64>(remainder);
    if (is_32bit)
        return static_cast<Int64>(static_cast<Int32>(static_cast<UInt32>(truncated)));
    return static_cast<Int64>(truncated);
}

Int64 floorDiv(Int64 a, Int64 b)
{
    Int64 q = a / b;
    if ((a % b != 0) && ((a < 0) != (b < 0)))
        --q;
    return q;
}

/// Howard Hinnant's civil-from-days algorithm.
void civilFromDays(Int64 z, Int64 & y, unsigned & m, unsigned & d)
{
    z += 719468;
    Int64 era = floorDiv(z, 146097);
    unsigned doe = static_cast<unsigned>(z - era * 146097);
    unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    Int64 year = static_cast<Int64>(yoe) + era * 400;
    unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    unsigned mp = (5 * doy + 2) / 153;
    d = doy - (153 * mp + 2) / 5 + 1;
    m = mp + (mp < 10 ? 3 : static_cast<unsigned>(-9));
    y = year + (m <= 2 ? 1 : 0);
}

enum class SourceValueKind
{
    Integer,   /// int32 / int64 (also date days and timestamp micros)
    String,
    Unsupported
};

/// Decoded min/max of one parquet column across all row groups, in encoded-bytes form
/// for equality and in decoded form for transforms.
struct ColumnBounds
{
    bool has_bounds = false;
    /// Some row group with non-null values has no min/max, so the bounds do not cover every row.
    bool incomplete = false;
    /// For Integer bounds: whether the parquet physical type is INT32 (4-byte LE serialization)
    /// rather than INT64 (8-byte). Decided by the physical type, never by the value range.
    bool int_is_32bit = false;
    Int64 min_int = 0;
    Int64 max_int = 0;
    String min_str;
    String max_str;
    SourceValueKind kind = SourceValueKind::Unsupported;
};

template <typename T>
T decodeLE(const String & bytes)
{
    T value = 0;
    memcpy(&value, bytes.data(), std::min(bytes.size(), sizeof(T)));
    return value;
}

/// Statistics of one data file derived from its parquet footer.
struct ParquetFileStats
{
    Int64 record_count = 0;
    Int64 file_size_in_bytes = 0;
    DataFileColumnStatistics columns;
};

struct AnalyzedFile
{
    String registration_path;   /// path form stored in the manifest
    String storage_path;        /// resolved path used for reads
    ParquetFileStats stats;
    /// Has an entry for every table column present in the file, with or without statistics.
    std::unordered_map<Int32, ColumnBounds> bounds_by_field_id;
    /// Field ids whose null count is known for every row group of the file.
    std::unordered_map<Int32, Int64> complete_null_counts;
    /// Field ids whose parquet column cannot hold nulls (it and all its parents are `REQUIRED`).
    std::unordered_set<Int32> non_nullable_field_ids;
    /// Field ids whose parquet leaf is `REQUIRED` itself, so that its nulls are nulls of an optional parent.
    std::unordered_set<Int32> leaf_required_field_ids;
    /// The top-level table columns present in the file, by field id, and whether each is a group (a struct, list or map)
    /// rather than a leaf in the file.
    std::unordered_map<Int64, bool> top_level_is_group_by_field_id;
    /// No column of the file has a field id, so that a reader finds its columns by the name mapping. A reader ignores the
    /// mapping for a file with field ids, even if some of its columns have none: such a column that is not in the table
    /// is not read, and one that is would be rejected by `findFieldNode`.
    bool lacks_field_ids = false;
};

/// A node of the parquet schema tree.
struct ParquetSchemaNode
{
    String name;
    bool repeated = false;
    bool optional = false;
    bool annotated_list = false;
    bool annotated_map = false;
    std::optional<Int32> field_id;
    std::vector<ParquetSchemaNode> children;
    /// For a leaf, its index in `FooterMetadata::columns`.
    size_t leaf_index = 0;

    [[nodiscard]] bool isGroup() const { return !children.empty(); }
};

/// The child of `parent` that a reader reads as the table field: matched by the field id if the child has one, and by
/// the names of the field (`field_names`) otherwise: the names that the name mapping of the table lists for its id, which
/// include the names the column had before a rename. So a column renamed in the table, or written under another name,
/// is still found by its id or by its mapped name, and a column of the table name with another id is another column.
///
/// Readers use the names only for a file in which no column has a field id: in a file with field ids, a column without
/// one is not found by its name. So such a column, which a reader would not see, is rejected if it has a name of the
/// field, rather than registered with values and statistics that a reader does not read.
const ParquetSchemaNode * findFieldNode(
    const ParquetSchemaNode & parent,
    const FieldNamesById & field_names,
    bool file_has_field_ids,
    Int64 field_id,
    const String & path,
    const String & registration_path)
{
    const auto names_it = field_names.find(field_id);
    const auto matches_name = [&](const String & name)
    {
        return names_it != field_names.end() && std::find(names_it->second.begin(), names_it->second.end(), name) != names_it->second.end();
    };
    const ParquetSchemaNode * found = nullptr;
    for (const auto & child : parent.children)
    {
        if (child.field_id ? static_cast<Int64>(*child.field_id) != field_id : !matches_name(child.name))
            continue;
        if (!child.field_id && file_has_field_ids)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: column '{}' of the parquet file {} has no field id, but other columns of the file have field ids, so "
                "readers do not find it by its name for the table column '{}' (field id {}). Write all columns of the file with "
                "field ids, or none",
                child.name, registration_path, path, field_id);
        if (found)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: the parquet file {} has more than one column for the table column '{}' (field id {}), which is ambiguous",
                registration_path, path, field_id);
        found = &child;
    }
    return found;
}

/// The parts of the parquet schema that `Parquet::FooterMetadata` does not expose.
struct ParquetSchemaInfo
{
    /// The field id of every leaf column, in the order of `FooterMetadata::columns`.
    std::vector<std::optional<Int32>> leaf_field_ids;
    /// The top-level columns of the file.
    ParquetSchemaNode root;
    /// Whether any element of the schema has a field id: then readers ignore the name mapping for the whole file.
    bool has_field_ids = false;
};

ParquetSchemaInfo inspectParquetSchema(
    const Parquet::parq::FileMetaData & metadata, const String & registration_path, UInt64 max_parser_depth)
{
    using Parquet::parq::ConvertedType;
    using Parquet::parq::FieldRepetitionType;

    ParquetSchemaInfo info;
    const auto & schema = metadata.schema;
    if (schema.empty())
        return info;

    size_t pos = 1;
    /// The schema is untrusted, so its depth is bounded like in the parquet reader: the recursions over the tree built
    /// here, and its destruction, are bounded with it.
    std::function<ParquetSchemaNode(size_t)> walk = [&](size_t depth) -> ParquetSchemaNode
    {
        if (max_parser_depth != 0 && depth > max_parser_depth)
            throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
                "add_files: the parquet schema of {} is nested deeper than the limit ({}). It can be raised with the setting "
                "'max_parser_depth', but a very deeply nested schema is rarely intentional",
                registration_path, max_parser_depth);
        if (pos >= schema.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files: the parquet schema of {} is malformed", registration_path);
        const auto & element = schema[pos++];
        ParquetSchemaNode node;
        node.name = element.name;
        if (element.__isset.repetition_type)
        {
            node.repeated = element.repetition_type == FieldRepetitionType::REPEATED;
            node.optional = element.repetition_type == FieldRepetitionType::OPTIONAL;
        }
        if (element.__isset.field_id)
        {
            node.field_id = element.field_id;
            info.has_field_ids = true;
        }
        node.annotated_list = (element.__isset.converted_type && element.converted_type == ConvertedType::LIST)
            || (element.__isset.logicalType && element.logicalType.__isset.LIST);
        node.annotated_map = (element.__isset.converted_type
                && (element.converted_type == ConvertedType::MAP || element.converted_type == ConvertedType::MAP_KEY_VALUE))
            || (element.__isset.logicalType && element.logicalType.__isset.MAP);
        const Int32 children = element.__isset.num_children ? element.num_children : 0;
        if (children > 0)
        {
            node.children.reserve(children);
            for (Int32 i = 0; i < children; ++i)
                node.children.push_back(walk(depth + 1));
            return node;
        }
        node.leaf_index = info.leaf_field_ids.size();
        info.leaf_field_ids.push_back(node.field_id);
        return node;
    };

    const Int32 top_level_count = schema[0].__isset.num_children ? schema[0].num_children : 0;
    for (Int32 i = 0; i < top_level_count; ++i)
    {
        info.root.children.push_back(walk(/* depth */ 1));
    }

    /// A reader finds a column by name, and the parquet reader names a nested column by its dotted path, so two columns
    /// with one path are ambiguous: two columns of a group with one name, and also a top-level column `s.a` and the field
    /// `a` of a struct `s`. Their statistics would be merged into one field, and the reader rejects the file.
    std::unordered_set<String> paths;
    std::function<void(const ParquetSchemaNode &, const String &)> reject_duplicates = [&](const ParquetSchemaNode & node, const String & path)
    {
        for (const auto & child : node.children)
        {
            const String child_path = path.empty() ? child.name : path + "." + child.name;
            if (!paths.insert(child_path).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "add_files: the parquet file {} has more than one column '{}', which is ambiguous", registration_path, child_path);
            reject_duplicates(child, child_path);
        }
    };
    reject_duplicates(info.root, "");
    return info;
}

/// Adds a count read from a parquet footer, which is untrusted, so it must be non-negative and must not overflow.
void addFooterCount(Int64 & accumulator, Int64 value, const char * what, const String & registration_path)
{
    Int64 sum = 0;
    if (value < 0 || common::addOverflow(accumulator, value, sum))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: the parquet footer of {} has an invalid {} ({}): it is negative or overflows the total",
            registration_path, what, value);
    accumulator = sum;
}

/// Check that the parquet column has exactly the representation that the Iceberg type requires,
/// so that its statistics can be used as Iceberg bounds and partition values as they are.
/// Other representations (e.g. decimals, millisecond or nanosecond timestamps, INT96, widening
/// INT32 to long) are rejected rather than converted.
void checkParquetColumnType(
    const Parquet::FooterMetadata::Column & column, const String & iceberg_type, const String & registration_path)
{
    using Parquet::parq::Type;
    const auto physical_type = column.physical_type;
    /// `FooterMetadata` spells the logical type as parquet-cpp does, and "None" stands for no logical type.
    const String & logical_type = column.logical_type;
    const bool no_logical_type = logical_type == "None";

    auto is_int_of_width = [&](int bit_width)
    {
        return no_logical_type || logical_type == fmt::format("Int(bitWidth={}, isSigned=true)", bit_width);
    };

    bool matches = false;
    if (iceberg_type == "int")
        matches = physical_type == Type::INT32 && is_int_of_width(32);
    else if (iceberg_type == "long")
        matches = physical_type == Type::INT64 && is_int_of_width(64);
    else if (iceberg_type == "string")
        matches = physical_type == Type::BYTE_ARRAY && (no_logical_type || logical_type == "String");
    else if (iceberg_type == "date")
        matches = physical_type == Type::INT32 && logical_type == "Date";
    else if (iceberg_type == "timestamp" || iceberg_type == "timestamptz")
    {
        /// Iceberg `timestamp` is written with `isAdjustedToUTC=false` and `timestamptz` with `isAdjustedToUTC=true`.
        /// A file of the other kind has the same microsecond payload but different semantics, so it is rejected.
        const String adjusted_to_utc = iceberg_type == "timestamptz" ? "true" : "false";
        matches = physical_type == Type::INT64
            && logical_type.starts_with(fmt::format("Timestamp(isAdjustedToUTC={}, ", adjusted_to_utc))
            && logical_type.contains("timeUnit=microseconds,");
    }
    else if (iceberg_type == "boolean")
        matches = physical_type == Type::BOOLEAN;
    else if (iceberg_type == "float")
        matches = physical_type == Type::FLOAT;
    else if (iceberg_type == "double")
        matches = physical_type == Type::DOUBLE;
    else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files: column '{}' of file {} has Iceberg type '{}', which add_files does not support yet",
            column.path, registration_path, iceberg_type);

    if (!matches)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: column '{}' of file {} is stored as parquet type {} ({}), which does not match the Iceberg type '{}' "
            "of the table column",
            column.path, registration_path,
            physical_type ? Parquet::parq::_Type_VALUES_TO_NAMES.at(*physical_type) : "UNKNOWN",
            logical_type, iceberg_type);
}

struct NestedTypeCheckContext
{
    const VectorWithMemoryTracking<Parquet::FooterMetadata::Column> & leaf_columns;
    const String & registration_path;
    const FieldNamesById & field_names;
    bool file_has_field_ids = false;
    bool allow_missing_columns = false;
};

/// A primitive table column is checked by its column path with the leaves of the file, so a group of the file with
/// the name of the column does not reach that check: its leaves have other paths, and the column would look missing.
void checkPrimitiveIsNotGroup(const ParquetSchemaNode & node, const String & path, const String & primitive_type, const String & registration_path)
{
    if (node.isGroup() || node.repeated)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: column '{}' of file {} is a group or repeated in the file, but the primitive '{}' in the table schema",
            path, registration_path, primitive_type);
}

/// Check that the parquet node has the shape and the leaf types of the Iceberg type, including the descendants of lists
/// and maps, which the checks by column path do not see: their parquet paths have the extra repeated level. The
/// statistics of such descendants are not used, but a reader would misread or fail on a wrong type.
void checkNestedParquetType(
    const Poco::Dynamic::Var & type_var,
    Int64 field_id,
    bool required,
    const ParquetSchemaNode & node,
    const String & path,
    bool inside_collection,
    NestedTypeCheckContext & check)
{
    if (node.field_id && static_cast<Int64>(*node.field_id) != field_id)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: column '{}' of file {} has the parquet field id {}, but the table column of that path has the Iceberg "
            "field id {}",
            path, check.registration_path, *node.field_id, field_id);
    /// The null counts of the leaves do not tell a null struct, list or map from a null descendant, nor, inside a list or a
    /// map, a null element from a null ancestor. So a required group anywhere, and a required field inside a list or a map,
    /// must be required in the file. A required primitive outside of lists and maps is checked by its null counts instead.
    if (required && node.optional && (inside_collection || !type_var.isString()))
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "add_files: column '{}' of file {} is optional in the file, but required in the table schema",
            path, check.registration_path);

    if (type_var.isString())
    {
        checkPrimitiveIsNotGroup(node, path, type_var.extract<String>(), check.registration_path);
        checkParquetColumnType(check.leaf_columns[node.leaf_index], type_var.extract<String>(), check.registration_path);
        return;
    }

    const auto & type_obj = type_var.extract<Poco::JSON::Object::Ptr>();
    const String kind = type_obj->getValue<String>(Iceberg::f_type);
    if (!node.isGroup() || node.repeated)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: column '{}' of file {} is a scalar or repeated in the file, but a {} in the table schema",
            path, check.registration_path, kind);

    if (kind == "struct")
    {
        if (node.annotated_list || node.annotated_map)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: column '{}' of file {} is a list or a map in the file, but a struct in the table schema",
                path, check.registration_path);
        for (const auto & nested_var : *type_obj->getArray(Iceberg::f_fields))
        {
            const auto & nested = nested_var.extract<Poco::JSON::Object::Ptr>();
            const String nested_name = nested->getValue<String>(Iceberg::f_name);
            const String nested_path = path + "." + nested_name;
            const auto nested_type = nested->get(Iceberg::f_type);
            const bool nested_required = nested->has(Iceberg::f_required) && nested->getValue<bool>(Iceberg::f_required);
            const auto * child = findFieldNode(
                node, check.field_names, check.file_has_field_ids, nested->getValue<Int64>(Iceberg::f_id), nested_path,
                check.registration_path);
            /// Outside of lists and maps, a primitive struct field has a column path and is checked with the other columns.
            /// But a required field that the present struct lacks is null wherever the struct is not, whatever the
            /// requiredness of the struct: the check by column path does not see that the struct is present.
            if (!inside_collection && nested_type.isString())
            {
                if (child)
                    checkPrimitiveIsNotGroup(*child, nested_path, nested_type.extract<String>(), check.registration_path);
                else if (nested_required)
                    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "add_files: file {} lacks column '{}', which is required in the table schema",
                        check.registration_path, nested_path);
                continue;
            }
            if (!child)
            {
                if (nested_required)
                    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "add_files: file {} lacks column '{}', which is required in the table schema",
                        check.registration_path, nested_path);
                if (!check.allow_missing_columns)
                    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "add_files: file {} lacks column '{}' present in the table schema; "
                        "pass allow_missing_columns = 1 to register it anyway (its values will read as NULL)",
                        check.registration_path, nested_path);
                continue;
            }
            checkNestedParquetType(
                nested_type, nested->getValue<Int64>(Iceberg::f_id), nested_required, *child, nested_path, inside_collection, check);
        }
        return;
    }

    /// Only the standard three-level encoding: `<list> (LIST) { repeated group list { <element> } }` and
    /// `<map> (MAP) { repeated group key_value { <key>; <value> } }`, as the Iceberg spec requires of writers.
    const bool is_list = kind == "list";
    if (!is_list && kind != "map")
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files: column '{}' of file {} has the Iceberg type '{}', which add_files does not support yet",
            path, check.registration_path, kind);
    if (is_list ? !node.annotated_list : !node.annotated_map)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: column '{}' of file {} is not annotated as a {} in the file, but is a {} in the table schema",
            path, check.registration_path, kind, kind);
    const size_t expected_children = is_list ? 1 : 2;
    if (node.children.size() != 1 || !node.children[0].repeated || node.children[0].children.size() != expected_children)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files: the {} column '{}' of file {} does not use the standard three-level parquet encoding, "
            "which add_files requires",
            kind, path, check.registration_path);
    const auto & repeated = node.children[0];

    if (is_list)
    {
        checkNestedParquetType(
            type_obj->get(Iceberg::f_element), type_obj->getValue<Int64>(Iceberg::f_element_id),
            type_obj->has(Iceberg::f_element_required) && type_obj->getValue<bool>(Iceberg::f_element_required),
            repeated.children[0], path + ".element", /* inside_collection */ true, check);
        return;
    }
    checkNestedParquetType(
        type_obj->get(Iceberg::f_key), type_obj->getValue<Int64>(Iceberg::f_key_id), /* required */ true,
        repeated.children[0], path + ".key", /* inside_collection */ true, check);
    checkNestedParquetType(
        type_obj->get(Iceberg::f_value), type_obj->getValue<Int64>(Iceberg::f_value_id),
        type_obj->has(Iceberg::f_value_required) && type_obj->getValue<bool>(Iceberg::f_value_required),
        repeated.children[1], path + ".value", /* inside_collection */ true, check);
}

ColumnBounds aggregateColumnBounds(
    Int64 chunk_num_values,
    const std::optional<Parquet::FooterMetadata::Statistics> & stats,
    std::optional<Parquet::parq::Type::type> physical_type,
    ColumnBounds acc)
{
    using Parquet::parq::Type;
    if (!stats || !stats->min || !stats->max)
    {
        /// Only a row group whose values are all null may lack min/max.
        if (!stats || !stats->null_count || *stats->null_count != chunk_num_values)
            acc.incomplete = true;
        return acc;
    }

    const String encoded_min(*stats->min);
    const String encoded_max(*stats->max);

    SourceValueKind kind = SourceValueKind::Unsupported;
    if (physical_type == Type::INT32 || physical_type == Type::INT64)
        kind = SourceValueKind::Integer;
    else if (physical_type == Type::BYTE_ARRAY || physical_type == Type::FIXED_LEN_BYTE_ARRAY)
        kind = SourceValueKind::String;

    if (kind == SourceValueKind::Unsupported)
        return acc;

    if (!acc.has_bounds)
    {
        acc.kind = kind;
        if (kind == SourceValueKind::Integer)
        {
            acc.int_is_32bit = physical_type == Type::INT32;
            acc.min_int = physical_type == Type::INT32 ? Int64(decodeLE<Int32>(encoded_min)) : decodeLE<Int64>(encoded_min);
            acc.max_int = physical_type == Type::INT32 ? Int64(decodeLE<Int32>(encoded_max)) : decodeLE<Int64>(encoded_max);
        }
        else
        {
            acc.min_str = encoded_min;
            acc.max_str = encoded_max;
        }
        acc.has_bounds = true;
        return acc;
    }

    if (kind != acc.kind)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "add_files: statistics of one column have different physical types");

    if (kind == SourceValueKind::Integer)
    {
        Int64 this_min = physical_type == Type::INT32 ? Int64(decodeLE<Int32>(encoded_min)) : decodeLE<Int64>(encoded_min);
        Int64 this_max = physical_type == Type::INT32 ? Int64(decodeLE<Int32>(encoded_max)) : decodeLE<Int64>(encoded_max);
        acc.min_int = std::min(acc.min_int, this_min);
        acc.max_int = std::max(acc.max_int, this_max);
    }
    else
    {
        acc.min_str = std::min(acc.min_str, encoded_min);
        acc.max_str = std::max(acc.max_str, encoded_max);
    }
    return acc;
}

/// Read the parquet footer of one file and derive its Iceberg statistics and per-column bounds.
AnalyzedFile analyzeFile(
    const String & registration_path,
    const IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const std::unordered_map<Int64, String> & iceberg_type_by_field_id,
    const Poco::JSON::Array::Ptr & schema_fields,
    const FieldNamesById & field_names,
    bool allow_missing_columns,
    const ContextPtr & context,
    const FormatSettings & format_settings)
{
    AnalyzedFile result;
    result.registration_path = registration_path;

    IcebergPathFromMetadata metadata_path = IcebergPathFromMetadata::deserialize(registration_path);
    result.storage_path = resolver.resolve(metadata_path);

    auto object_metadata = object_storage->tryGetObjectMetadata(result.storage_path, /* with_tags */ false);
    if (!object_metadata.has_value())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files: file {} does not exist", registration_path);
    result.stats.file_size_in_bytes = static_cast<Int64>(object_metadata->size_bytes);

    std::optional<Parquet::FooterMetadata> footer;
    try
    {
        auto buffer = object_storage->readObject(StoredObject(result.storage_path), context->getReadSettings());
        footer.emplace(Parquet::FooterMetadata::read(*buffer, format_settings));
    }
    catch (...)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: failed to read the parquet footer of {} ({}). The file may be truncated "
            "or still being written by another process; registering such a file is the caller's responsibility. "
            "Original error: {}",
            registration_path, result.storage_path, getCurrentExceptionMessage(false));
    }

    addFooterCount(result.stats.record_count, footer->metadata().num_rows, "row count", registration_path);

    /// Validate the type of every table column present in the file. The leaves of lists and maps are checked as a
    /// tree below, and are registered without bounds.
    std::unordered_set<Int32> columns_with_bounds;
    const auto & leaf_columns = footer->columns();
    const auto schema_info = inspectParquetSchema(footer->metadata(), registration_path, format_settings.max_parser_depth);
    if (schema_info.leaf_field_ids.size() != leaf_columns.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files: the parquet schema of {} is inconsistent", registration_path);
    for (const auto & descriptor : leaf_columns)
    {
        /// The row lineage of the file would take precedence over the row ids that the new snapshot assigns, and a row
        /// id copied from another table would repeat in this one.
        if (descriptor.path == "_row_id" || descriptor.path == "_last_updated_sequence_number")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: file {} has the row lineage column '{}', which cannot be registered: its values come from another table",
                registration_path, descriptor.path);
    }

    /// The table field of each leaf, used for the type checks and for the statistics below. The leaves are matched level
    /// by level of the tree as a reader matches them, not by their dotted column paths: the path `s.a` is both a leaf `a`
    /// of a group `s`, and a top-level column that is named `s.a`. The leaves of lists and maps are not matched: they
    /// are checked as a tree below, and are registered without statistics.
    std::vector<std::optional<Int32>> leaf_table_field_ids(leaf_columns.size());
    std::function<void(const Poco::JSON::Array::Ptr &, const ParquetSchemaNode &, const String &)> match_leaves
        = [&](const Poco::JSON::Array::Ptr & fields, const ParquetSchemaNode & parent, const String & parent_path)
    {
        for (const auto & field_var : *fields)
        {
            const auto & field = field_var.extract<Poco::JSON::Object::Ptr>();
            const String name = field->getValue<String>(Iceberg::f_name);
            const String path = parent_path.empty() ? name : parent_path + "." + name;
            const Int64 field_id = field->getValue<Int64>(Iceberg::f_id);
            const auto * node = findFieldNode(parent, field_names, schema_info.has_field_ids, field_id, path, registration_path);
            if (!node)
                continue;
            const auto type_var = field->get(Iceberg::f_type);
            if (type_var.isString())
            {
                if (!node->isGroup() && !node->repeated)
                {
                    leaf_table_field_ids[node->leaf_index] = static_cast<Int32>(field_id);
                    if (!node->optional)
                        result.leaf_required_field_ids.insert(static_cast<Int32>(field_id));
                }
                continue;
            }
            const auto & type_obj = type_var.extract<Poco::JSON::Object::Ptr>();
            if (type_obj->getValue<String>(Iceberg::f_type) == "struct" && node->isGroup())
                match_leaves(type_obj->getArray(Iceberg::f_fields), *node, path);
        }
    };
    match_leaves(schema_fields, schema_info.root, "");

    for (size_t leaf = 0; leaf < leaf_columns.size(); ++leaf)
    {
        if (!leaf_table_field_ids[leaf])
            continue;
        const Int32 field_id = *leaf_table_field_ids[leaf];
        const auto & descriptor = leaf_columns[leaf];
        auto type_it = iceberg_type_by_field_id.find(field_id);
        if (type_it == iceberg_type_by_field_id.end())
            continue;
        checkParquetColumnType(descriptor, type_it->second, registration_path);
        columns_with_bounds.insert(field_id);
        if (descriptor.max_definition_level == 0)
            result.non_nullable_field_ids.insert(field_id);
    }

    /// Check every struct, list and map column as a tree: the leaves of lists and maps are not found by column path above,
    /// and the requiredness of a group is not seen by the checks of its leaves. A missing top-level group is checked here
    /// like a missing nested one: the checks by column path see only primitive leaves outside of lists and maps, so they
    /// would miss a struct whose descendants are all lists or maps.
    NestedTypeCheckContext nested_check{leaf_columns, registration_path, field_names, schema_info.has_field_ids, allow_missing_columns};
    for (const auto & field_var : *schema_fields)
    {
        const auto & field = field_var.extract<Poco::JSON::Object::Ptr>();
        const auto type_var = field->get(Iceberg::f_type);
        const String name = field->getValue<String>(Iceberg::f_name);
        const Int64 field_id = field->getValue<Int64>(Iceberg::f_id);
        const auto * node = findFieldNode(schema_info.root, field_names, schema_info.has_field_ids, field_id, name, registration_path);
        if (node)
            result.top_level_is_group_by_field_id[field_id] = node->isGroup();
        if (type_var.isString())
        {
            if (node)
                checkPrimitiveIsNotGroup(*node, name, type_var.extract<String>(), registration_path);
            continue;
        }
        const bool required = field->has(Iceberg::f_required) && field->getValue<bool>(Iceberg::f_required);
        if (!node)
        {
            if (required)
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "add_files: file {} lacks column '{}', which is required in the table schema", registration_path, name);
            if (!allow_missing_columns)
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "add_files: file {} lacks column '{}' present in the table schema; "
                    "pass allow_missing_columns = 1 to register it anyway (its values will read as NULL)",
                    registration_path, name);
            continue;
        }
        checkNestedParquetType(type_var, field_id, required, *node, name, /* inside_collection */ false, nested_check);
    }
    result.lacks_field_ids = !schema_info.has_field_ids;

    std::unordered_map<Int32, Int64> column_sizes;
    std::unordered_map<Int32, Int64> value_counts;
    std::unordered_map<Int32, Int64> null_value_counts;
    std::unordered_set<Int32> incomplete_null_counts;
    std::unordered_map<Int32, ColumnBounds> bounds;

    for (size_t rg = 0; rg < footer->metadata().row_groups.size(); ++rg)
    {
        for (size_t col = 0; col < leaf_columns.size(); ++col)
        {
            const auto & column = footer->columnChunk(rg, col);
            if (!leaf_table_field_ids[col])
                continue;
            const Int32 field_id = *leaf_table_field_ids[col];

            addFooterCount(column_sizes[field_id], column.total_compressed_size, "column size", registration_path);
            addFooterCount(value_counts[field_id], column.num_values, "value count", registration_path);
            const auto stats = footer->statistics(rg, col);
            if (stats && stats->null_count)
                addFooterCount(null_value_counts[field_id], *stats->null_count, "null count", registration_path);
            else
                incomplete_null_counts.insert(field_id);

            if (columns_with_bounds.contains(field_id))
                bounds[field_id] = aggregateColumnBounds(column.num_values, stats, leaf_columns[col].physical_type, std::move(bounds[field_id]));
            else
                bounds.try_emplace(field_id);
        }
    }

    for (const auto & [field_id, size] : column_sizes)
        result.stats.columns.column_sizes.emplace_back(field_id, size);
    for (const auto & [field_id, count] : value_counts)
        result.stats.columns.value_counts.emplace_back(field_id, count);
    for (const auto & [field_id, count] : null_value_counts)
    {
        if (incomplete_null_counts.contains(field_id))
            continue;
        result.stats.columns.null_value_counts.emplace_back(field_id, count);
        result.complete_null_counts.emplace(field_id, count);
    }
    for (auto & [field_id, bound] : bounds)
    {
        if (bound.incomplete)
            bound.has_bounds = false;
        if (!bound.has_bounds)
            continue;
        if (bound.kind == SourceValueKind::Integer)
        {
            /// Pass the parquet plain encoding through: both parquet statistics and Iceberg
            /// bounds store fixed-width numerics little-endian, with the width of the parquet
            /// physical type (INT32 -> 4 bytes, INT64 -> 8 bytes).
            String lower_bytes;
            String upper_bytes;
            if (bound.int_is_32bit)
            {
                Int32 lo = static_cast<Int32>(bound.min_int);
                Int32 hi = static_cast<Int32>(bound.max_int);
                lower_bytes.resize(sizeof(Int32));
                upper_bytes.resize(sizeof(Int32));
                memcpy(lower_bytes.data(), &lo, sizeof(Int32));
                memcpy(upper_bytes.data(), &hi, sizeof(Int32));
            }
            else
            {
                Int64 lo = bound.min_int;
                Int64 hi = bound.max_int;
                lower_bytes.resize(sizeof(Int64));
                upper_bytes.resize(sizeof(Int64));
                memcpy(lower_bytes.data(), &lo, sizeof(Int64));
                memcpy(upper_bytes.data(), &hi, sizeof(Int64));
            }
            result.stats.columns.lower_bounds.emplace_back(field_id, std::move(lower_bytes));
            result.stats.columns.upper_bounds.emplace_back(field_id, std::move(upper_bytes));
        }
        else
        {
            String lower_bytes = bound.min_str;
            String upper_bytes = bound.max_str;
            result.stats.columns.lower_bounds.emplace_back(field_id, std::move(lower_bytes));
            result.stats.columns.upper_bounds.emplace_back(field_id, std::move(upper_bytes));
        }
    }

    result.bounds_by_field_id = std::move(bounds);
    return result;
}

/// The value one partition field takes for a file, proven identical for every row in the file.
struct PartitionFieldValue
{
    String column_name;
    Field value;        /// Null when the transform is void or the column has only nulls
    DataTypePtr type;   /// ClickHouse type used for manifest tuple serialization
};

/// Derive the partition tuple of one file from its per-column bounds and prove that every row
/// in the file belongs to that single partition. Fails with an error naming the file and the
/// offending column when a file spans partitions.
PartitionFieldValue derivePartitionField(
    const Poco::JSON::Object::Ptr & spec_field,
    const AnalyzedFile & file,
    const std::unordered_map<Int64, NameAndTypePair> & source_columns,
    const std::unordered_map<Int64, String> & iceberg_type_by_field_id)
{
    Int64 source_id = spec_field->getValue<Int64>(Iceberg::f_source_id);
    String transform = spec_field->getValue<String>(Iceberg::f_transform);
    String field_name = spec_field->getValue<String>(Iceberg::f_name);

    PartitionFieldValue result;
    result.column_name = field_name;

    auto source_it = source_columns.find(source_id);
    if (source_it == source_columns.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: partition field '{}' refers to source id {} which is not in the current schema", field_name, source_id);
    const NameAndTypePair & source_column = source_it->second;

    if (transform == "void")
    {
        result.value = Null();
        /// The value is always null, so the partition field must be able to hold it even if the source column cannot.
        result.type = makeNullable(source_column.type);
        return result;
    }

    /// Parse bucket[N] / truncate[N].
    auto bracket = transform.find('[');
    String transform_name = bracket == String::npos ? transform : transform.substr(0, bracket);
    Int64 transform_argument = 0;
    if (bracket != String::npos)
    {
        const char * begin = transform.data() + bracket + 1;
        const char * end = transform.data() + transform.size() - 1;
        auto [ptr, ec] = std::from_chars(begin, end, transform_argument);
        if (ec != std::errc() || ptr != end || transform.back() != ']' || transform_argument <= 0)
            throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "add_files: partition field '{}' has malformed transform '{}'", field_name, transform);
    }

    if ((transform_name == "bucket" || transform_name == "truncate") && transform_argument <= 0)
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "add_files: partition field '{}' has malformed transform '{}': the width in [N] is required", field_name, transform);

    if (transform_name == "bucket")
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files: partition field '{}' uses the bucket transform, which cannot be validated from "
            "file statistics alone (two different values may share a bucket with a third outside it). "
            "Files for bucket-partitioned tables are not supported yet", field_name);

    if (auto type_it = iceberg_type_by_field_id.find(source_id);
        type_it != iceberg_type_by_field_id.end()
        && (type_it->second == "boolean" || type_it->second == "float" || type_it->second == "double"))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files: partition field '{}' uses the {} transform on the {} column '{}', whose partition value cannot be "
            "derived from file statistics yet. Only integer, date, timestamp and string source columns are supported",
            field_name, transform, type_it->second, source_column.name);

    auto bounds_it = file.bounds_by_field_id.find(static_cast<Int32>(source_id));
    if (bounds_it == file.bounds_by_field_id.end() || !bounds_it->second.has_bounds)
    {
        /// The partition value is null only if every row has null in the source column: the column is
        /// absent from the file (allowed by `allow_missing_columns`), or the footer proves that all of its
        /// values are null. Missing statistics alone prove nothing (writers drop them, e.g. for long values).
        if (bounds_it != file.bounds_by_field_id.end())
        {
            auto null_count_it = file.complete_null_counts.find(static_cast<Int32>(source_id));
            if (null_count_it == file.complete_null_counts.end() || null_count_it->second != file.stats.record_count)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "add_files: cannot derive the partition value of file {}: the parquet footer has no complete "
                    "min/max statistics for the partition source column '{}'",
                    file.registration_path, source_column.name);
        }
        result.value = Null();
        result.type = makeNullable(
            transform_name == "identity" || transform_name == "truncate" ? source_column.type : make_intrusive<DataTypeInt32>());
        return result;
    }
    const ColumnBounds & bounds = bounds_it->second;

    /// The bounds cover only the non-null values. A file that also has nulls spans the null partition and the
    /// partition of its values, and a file that may have nulls cannot be proven to span one partition.
    if (!file.non_nullable_field_ids.contains(static_cast<Int32>(source_id)))
    {
        auto null_count_it = file.complete_null_counts.find(static_cast<Int32>(source_id));
        if (null_count_it == file.complete_null_counts.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: cannot derive the partition value of file {}: the parquet footer has no complete null counts "
                "for the partition source column '{}'",
                file.registration_path, source_column.name);
        if (null_count_it->second != 0)
            throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "add_files: file {} spans more than one partition: column '{}' has {} null(s) and non-null values",
                file.registration_path, source_column.name, null_count_it->second);
    }

    auto iceberg_type_it = iceberg_type_by_field_id.find(source_id);
    const String iceberg_type = iceberg_type_it != iceberg_type_by_field_id.end() ? iceberg_type_it->second : "";
    bool is_timestamp = iceberg_type.starts_with("timestamp");
    bool is_date = iceberg_type == "date";

    if (transform_name == "identity")
    {
        bool equal = bounds.kind == SourceValueKind::Integer ? bounds.min_int == bounds.max_int : bounds.min_str == bounds.max_str;
        if (!equal)
            throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "add_files: file {} spans more than one partition: column '{}' has distinct min and max values",
                file.registration_path, source_column.name);
        if (bounds.kind == SourceValueKind::Integer)
        {
            if (is_date)
            {
                /// Mirrors the native writer: identity Date partition values are the raw day number,
                /// promoted to UInt64 for `Date` (ColumnVector<UInt16>) and Int64 for `Date32`.
                if (WhichDataType(removeNullable(source_column.type)).isDate32())
                    result.value = Field(Int64(bounds.min_int));
                else if (bounds.min_int >= 0 && bounds.min_int <= std::numeric_limits<UInt16>::max())
                    result.value = Field(UInt64(bounds.min_int));
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "add_files: date {} of column '{}' in file {} is out of the range of the table column type {}",
                        bounds.min_int, source_column.name, file.registration_path, source_column.type->getName());
            }
            else if (is_timestamp)
            {
                /// Mirrors the native writer: a DateTime64 partition column carries its raw
                /// decimal value (scale <= 6, i.e. microseconds for Iceberg timestamp types).
                auto scale = getDecimalScale(*removeNullable(source_column.type));
                result.value = Field(DecimalField<Decimal64>(Decimal64(bounds.min_int), scale));
            }
            else
            {
                result.value = Field(bounds.min_int);
            }
        }
        else
        {
            result.value = Field(bounds.min_str);
        }
        result.type = source_column.type;
        return result;
    }

    if (bounds.kind != SourceValueKind::Integer && transform_name != "truncate")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "add_files: partition field '{}' applies transform '{}' to a non-numeric column '{}'",
            field_name, transform, source_column.name);

    auto days_of = [&](Int64 v) { return is_timestamp ? floorDiv(v, 86400000000LL) : v; };
    auto year_of = [&](Int64 v)
    {
        Int64 y = 0;
        unsigned m = 0;
        unsigned d = 0;
        civilFromDays(days_of(v), y, m, d);
        return y - 1970;
    };
    auto month_of = [&](Int64 v)
    {
        Int64 y = 0;
        unsigned m = 0;
        unsigned d = 0;
        civilFromDays(days_of(v), y, m, d);
        return (y - 1970) * 12 + static_cast<Int64>(m) - 1;
    };

    Int64 lo = bounds.min_int;
    Int64 hi = bounds.max_int;
    Int64 lo_transformed = 0;
    Int64 hi_transformed = 0;

    if (transform_name == "year")
    {
        lo_transformed = year_of(lo);
        hi_transformed = year_of(hi);
    }
    else if (transform_name == "month")
    {
        lo_transformed = month_of(lo);
        hi_transformed = month_of(hi);
    }
    else if (transform_name == "day" || transform_name == "days" || transform_name == "date" || transform_name == "dates")
    {
        lo_transformed = days_of(lo);
        hi_transformed = days_of(hi);
    }
    else if (transform_name == "hour" || transform_name == "hours")
    {
        lo_transformed = floorDiv(lo, 3600000000LL);
        hi_transformed = floorDiv(hi, 3600000000LL);
    }
    else if (transform_name == "truncate")
    {
        if (bounds.kind == SourceValueKind::String)
        {
            String lo_trunc = truncateToCodePoints(bounds.min_str, static_cast<size_t>(transform_argument));
            String hi_trunc = truncateToCodePoints(bounds.max_str, static_cast<size_t>(transform_argument));
            if (lo_trunc != hi_trunc)
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "add_files: file {} spans more than one partition: truncated values of column '{}' differ",
                    file.registration_path, source_column.name);
            result.value = Field(lo_trunc);
            result.type = source_column.type;
            return result;
        }
        lo_transformed = truncateInteger(lo, transform_argument, bounds.int_is_32bit);
        hi_transformed = truncateInteger(hi, transform_argument, bounds.int_is_32bit);
    }
    else
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files: partition field '{}' uses unsupported transform '{}'", field_name, transform);
    }

    if (lo_transformed != hi_transformed)
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "add_files: file {} spans more than one partition: column '{}' maps to different '{}' buckets "
            "(min {} -> {}, max {} -> {})",
            file.registration_path, source_column.name, transform_name, lo, lo_transformed, hi, hi_transformed);

    result.value = Field(lo_transformed);
    result.type = transform_name == "truncate" ? source_column.type : make_intrusive<DataTypeInt32>();
    return result;
}

String partitionKeyToString(const std::vector<Field> & values)
{
    WriteBufferFromOwnString buf;
    for (const auto & value : values)
    {
        /// Length-prefixed, so that the tuples (1, 23) and (12, 3) never share a key.
        const String text = applyVisitor(FieldVisitorToString(), value);
        writeString(std::to_string(text.size()), buf);
        writeChar(':', buf);
        writeString(text, buf);
    }
    return buf.str();
}

/// Collect the paths of all data files live in the current snapshot, for duplicate detection.
/// The storage identities of the live data files: a filesystem names `a//b` and `a/b` the same file, an object key is a
/// byte string, which `IcebergPathResolver::storageIdentity` knows.
/// `on_progress` is called after each read and every few thousand entries, so that a long walk over a large snapshot can
/// keep the cleanup lease alive.
std::unordered_set<String> listLiveDataFiles(
    Poco::JSON::Object::Ptr metadata,
    const IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const FormatSettings & format_settings,
    const std::function<void()> & on_progress)
{
    std::unordered_set<String> live_paths;
    String manifest_list = getCurrentManifestListPath(metadata);
    if (manifest_list.empty())
        return live_paths;

    auto read_avro = [&](const String & path)
    {
        auto buffer = object_storage->readObject(
            StoredObject(resolver.resolve(IcebergPathFromMetadata::deserialize(path))), ReadSettings{});
        return AvroForIcebergDeserializer(std::move(buffer), IcebergPathFromMetadata::deserialize(path), format_settings);
    };

    auto manifest_list_reader = read_avro(manifest_list);
    on_progress();
    for (size_t i = 0; i < manifest_list_reader.rows(); ++i)
    {
        /// Only data manifests (content == 0) hold data files. The manifest list of format version 1 has no
        /// `content`, and all its manifests are data manifests.
        if (manifest_list_reader.hasPath(Iceberg::f_content)
            && manifest_list_reader.getValueFromRowByName(i, Iceberg::f_content, TypeIndex::Int32).safeGet<Int32>() != 0)
            continue;
        String manifest_path = manifest_list_reader.getValueFromRowByName(i, Iceberg::f_manifest_path).safeGet<String>();
        auto manifest_reader = read_avro(manifest_path);
        on_progress();
        for (size_t j = 0; j < manifest_reader.rows(); ++j)
        {
            if (j % 4096 == 4095)
                on_progress();
            auto entry = manifest_reader.getParsedManifestFileEntry(j);
            if (entry->status != ManifestEntryStatus::DELETED)
            {
                if (auto identity = resolver.tryStorageIdentity(entry->file_path_key))
                    live_paths.insert(std::move(*identity));
            }
        }
    }
    return live_paths;
}

Pipe resultToPipe(const AddFilesResult & result)
{
    Block header{
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "metric_name"),
        ColumnWithTypeAndName(make_intrusive<DataTypeInt64>(), "metric_value"),
    };

    MutableColumns columns = header.cloneEmptyColumns();
    auto add = [&](const char * name, Int64 value)
    {
        columns[0]->insert(String(name));
        columns[1]->insert(value);
    };

    add("files_registered", result.files_registered);
    add("rows_registered", result.rows_registered);
    add("bytes_registered", result.bytes_registered);
    add("partitions_touched", result.partitions_touched);
    add("manifests_written", result.manifests_written);

    const size_t rows = columns[0]->size();
    Chunk chunk(std::move(columns), rows);
    return Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(header)), std::move(chunk)));
}

}

AddFilesResult addFiles(
    const std::vector<String> & raw_paths,
    bool check_duplicate_files,
    bool allow_missing_columns,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_components,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & storage_id,
    OrphanCleanupLease & cleanup_lease)
{
    if (Poco::toLower(write_format) != "parquet")
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "add_files currently supports only Parquet data files, the table's write format is '{}'", write_format);

    const auto & resolver = persistent_components.path_resolver;
    LoggerPtr log = getLogger("IcebergAddFiles");
    FormatSettings format_settings = getFormatSettings(context);

    FileNamesGenerator filename_generator(
        resolver.getTableLocation(),
        /* use_uuid_in_metadata */ catalog != nullptr,
        CompressionMethod::None,
        write_format);

    Poco::JSON::Object::Ptr metadata;
    String base_catalog_metadata_location;

    /// Reads the latest metadata, through the catalog if there is one. A commit that lost to a concurrent one
    /// rebases the next attempt on the metadata that won.
    auto read_latest_metadata = [&]
    {
        auto [last_version, metadata_path, compression_method, catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
            object_storage,
            catalog,
            storage_id.getTableName(),
            persistent_components.table_path,
            data_lake_settings,
            persistent_components.metadata_cache,
            context,
            log.get(),
            persistent_components.table_uuid,
            persistent_components.metadata_compression_method,
            /* ignore_metadata_pointer_overrides */ true);
        base_catalog_metadata_location = std::move(catalog_metadata_location);
        filename_generator.setVersion(last_version + 1);
        filename_generator.setCompressionMethod(compression_method);
        /// The metadata is changed below (the name mapping), and the cached object is shared.
        metadata = deepCopy(getMetadataJSONObject(
            metadata_path,
            object_storage,
            persistent_components.metadata_cache,
            context,
            log,
            compression_method,
            persistent_components.table_uuid));
        upgradeLegacyMetadata(metadata);
    };
    read_latest_metadata();

    /// The table properties as of the analysis: the checks of the name mapping and the metrics modes depend on them.
    auto stringify_table_properties = [&]() -> String
    {
        if (!metadata->has(Iceberg::f_properties) || metadata->isNull(Iceberg::f_properties))
            return {};
        return stringifyJSON(metadata->getObject(Iceberg::f_properties), /* indent */ 0);
    };
    const String original_table_properties = stringify_table_properties();

    const Int64 original_schema_id = metadata->getValue<Int64>(Iceberg::f_current_schema_id);
    const Int64 partition_spec_id = metadata->getValue<Int64>(Iceberg::f_default_spec_id);
    Poco::JSON::Object::Ptr partition_spec = lookupPartitionSpec(metadata, partition_spec_id);
    Poco::JSON::Object::Ptr current_schema = lookupSchema(metadata, original_schema_id);
    Poco::JSON::Array::Ptr schema_fields = current_schema->getArray(Iceberg::f_fields);

    /// Column path -> field id and back, over all (including nested) leaf fields.
    auto column_path_to_field_id = IcebergSchemaProcessor::traverseSchema(schema_fields);
    std::unordered_map<Int64, String> field_id_to_column_path;
    for (const auto & [path, id] : column_path_to_field_id)
        field_id_to_column_path.emplace(id, path);

    /// Iceberg primitive type per field id (for date/timestamp transform scaling).
    auto iceberg_type_by_field_id = collectIcebergTypesByFieldId(schema_fields);

    /// Source columns for partition fields, from the ClickHouse schema (top-level fields only).
    /// The schema processor is populated lazily (e.g. by reads or native writes); on a freshly
    /// created table this add_files call may be the first operation, so register the current
    /// schema ourselves first.
    if (!persistent_components.schema_processor->hasClickHouseTableSchemaById(static_cast<Int32>(original_schema_id)))
        persistent_components.schema_processor->addIcebergTableSchema(current_schema);
    auto clickhouse_schema = persistent_components.schema_processor->getClickHouseTableSchemaById(static_cast<Int32>(original_schema_id));
    Block sample_block;
    for (const auto & name_and_type : *clickhouse_schema)
        sample_block.insert(ColumnWithTypeAndName(name_and_type.type, name_and_type.name));
    SharedHeader shared_sample_block = std::make_shared<const Block>(sample_block);

    std::unordered_map<Int64, NameAndTypePair> source_columns;
    Poco::JSON::Array::Ptr spec_fields = partition_spec->getArray(Iceberg::f_fields);
    for (const auto & spec_field_var : *spec_fields)
    {
        const auto & spec_field = spec_field_var.extract<Poco::JSON::Object::Ptr>();
        Int64 source_id = spec_field->getValue<Int64>(Iceberg::f_source_id);
        auto path_it = field_id_to_column_path.find(source_id);
        if (path_it == field_id_to_column_path.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "add_files: partition spec refers to source id {} which is not in the current schema", source_id);
        if (path_it->second.contains('.'))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "add_files: partition source column '{}' is nested; only top-level partition columns are supported", path_it->second);
        auto type_it = std::find_if(clickhouse_schema->begin(), clickhouse_schema->end(),
            [&](const NameAndTypePair & nt) { return nt.name == path_it->second; });
        if (type_it == clickhouse_schema->end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} not found in ClickHouse schema", path_it->second);
        source_columns.emplace(source_id, *type_it);
    }

    /// Expand trailing-slash paths. Registration paths are kept exactly as given (or produced
    /// by expansion): they must be in metadata form, i.e. prefixed by the table location, which
    /// is the same form native writes register in manifests.
    std::vector<String> paths = expandPaths(raw_paths, resolver, object_storage, log);
    for (const auto & path : paths)
    {
        if (!endsWithParquet(path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files: only .parquet files can be registered, got '{}'", path);
    }

    /// A column without a field id is found by the names of the name mapping of the table, if there is one: the mapping is
    /// kept as is, and the files are registered as a reader resolves them through it.
    const bool has_name_mapping = metadata->has(Iceberg::f_properties) && !metadata->isNull(Iceberg::f_properties)
        && metadata->getObject(Iceberg::f_properties)->has(name_mapping_property);
    const FieldNamesById field_names = has_name_mapping
        ? parseNameMappingNames(metadata->getObject(Iceberg::f_properties)->getValue<String>(name_mapping_property))
        : collectCurrentFieldNames(schema_fields);

    /// Read every file once: footer statistics + bounds.
    std::vector<AnalyzedFile> analyzed_files;
    analyzed_files.reserve(paths.size());
    for (const auto & path : paths)
    {
        cleanup_lease.renew();
        analyzed_files.push_back(analyzeFile(
            path, resolver, object_storage, iceberg_type_by_field_id, schema_fields, field_names,
            allow_missing_columns, context, format_settings));
    }

    /// A file without field ids is read through the existing default name mapping, if any. This is checked before the
    /// columns: a column that the mapping does not resolve would look missing from the file.
    if (has_name_mapping)
    {
        const String name_mapping = metadata->getObject(Iceberg::f_properties)->getValue<String>(name_mapping_property);
        for (const auto & file : analyzed_files)
        {
            if (file.lacks_field_ids)
                checkNameMappingResolvesSchema(name_mapping, current_schema, file.registration_path);
        }
    }

    /// The default name mapping lets readers find the columns of files without field ids. A catalog publishes the metadata
    /// itself and does not take the mapping from here, so the table must have it already.
    if (catalog)
    {
        if (!has_name_mapping)
        {
            for (const auto & file : analyzed_files)
            {
                if (file.lacks_field_ids)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "add_files: file {} has columns without parquet field ids, and the table, which is managed by a catalog, has no "
                        "`schema.name-mapping.default` property to read them by name. Set the property first or write the files with "
                        "field ids",
                        file.registration_path);
            }
        }
    }

    /// Validate the file's columns against the table schema. A missing column reads as NULL, which a
    /// required field must never return, so `allow_missing_columns` applies to optional fields only.
    const auto required_fields = collectRequiredLeafFields(schema_fields);
    for (const auto & file : analyzed_files)
    {
        for (const auto & [field_path, field_id] : column_path_to_field_id)
        {
            if (!iceberg_type_by_field_id.contains(field_id))
                continue;
            if (file.bounds_by_field_id.contains(static_cast<Int32>(field_id)))
            {
                /// A required field must have a value wherever its parent struct has one. Readers return the type
                /// default or fail for nulls in it, so the file must prove that the column has none: a column that
                /// is `REQUIRED` in the file has none of its own (a parent that is optional in the file is optional
                /// in the table too, or the checks of the tree have rejected the file), and the null counts of the
                /// leaf count also the nulls of an optional parent, so a count of zero proves it, and any other
                /// count is ambiguous.
                const bool in_every_row = required_fields.in_every_row.contains(field_id);
                if (required_fields.all.contains(field_id) && !file.leaf_required_field_ids.contains(static_cast<Int32>(field_id)))
                {
                    auto null_count_it = file.complete_null_counts.find(static_cast<Int32>(field_id));
                    if (null_count_it == file.complete_null_counts.end())
                        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                            "add_files: column '{}' of file {} is required in the table schema, but the file may contain "
                            "nulls in it: the column is optional in the file and the parquet footer has no complete null counts",
                            field_path, file.registration_path);
                    if (null_count_it->second != 0 && in_every_row)
                        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                            "add_files: column '{}' of file {} is required in the table schema, but the file contains {} null(s) in it",
                            field_path, file.registration_path, null_count_it->second);
                    if (null_count_it->second != 0)
                        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                            "add_files: column '{}' of file {} is required in the table schema wherever its parent struct has a "
                            "value, but the file may contain nulls in it: the column is optional in the file, and its {} null(s) "
                            "cannot be told from the nulls of the parent. Write the column as required in the file",
                            field_path, file.registration_path, null_count_it->second);
                }
                continue;
            }
            if (required_fields.in_every_row.contains(field_id))
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "add_files: file {} lacks column '{}', which is required in the table schema",
                    file.registration_path, field_path);
            if (!allow_missing_columns)
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "add_files: file {} lacks column '{}' present in the table schema; "
                    "pass allow_missing_columns = 1 to register it anyway (its values will read as NULL)",
                    file.registration_path, field_path);
        }
    }

    /// Lists and maps are not leaf fields of `iceberg_type_by_field_id`, so the loop above does not see them: a file must
    /// have each of them as a group. A missing one was checked by `analyzeFile`.
    for (const auto & file : analyzed_files)
    {
        for (const auto & field_var : *schema_fields)
        {
            const auto & field = field_var.extract<Poco::JSON::Object::Ptr>();
            auto type_var = field->get(Iceberg::f_type);
            if (type_var.isString())
                continue;
            const String kind = type_var.extract<Poco::JSON::Object::Ptr>()->getValue<String>(Iceberg::f_type);
            if (kind == "struct")
                continue;
            const String name = field->getValue<String>(Iceberg::f_name);
            auto top_level_it = file.top_level_is_group_by_field_id.find(field->getValue<Int64>(Iceberg::f_id));
            if (top_level_it != file.top_level_is_group_by_field_id.end() && !top_level_it->second)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "add_files: column '{}' of file {} is a scalar in the file, but a {} in the table schema",
                    name, file.registration_path, kind);
            }
        }
    }

    /// A column that is absent from a file reads as its `initial-default`, but the partition value derived for such a file
    /// is NULL. An identity partition value would win over the default on read, and any other transform would advertise a
    /// NULL partition in the manifest and its summary, so partition pruning would skip rows that match the default. Such a
    /// file cannot be registered without the column. Only `void` is exempt, because its partition value is always NULL.
    std::unordered_map<Int64, String> defaulted_partition_sources;
    for (const auto & spec_field_var : *spec_fields)
    {
        const auto & spec_field = spec_field_var.extract<Poco::JSON::Object::Ptr>();
        const String transform = spec_field->getValue<String>(Iceberg::f_transform);
        if (transform == "void")
            continue;
        const Int64 source_id = spec_field->getValue<Int64>(Iceberg::f_source_id);
        for (const auto & field_var : *schema_fields)
        {
            const auto & field = field_var.extract<Poco::JSON::Object::Ptr>();
            if (field->getValue<Int64>(Iceberg::f_id) == source_id && field->has("initial-default") && !field->isNull("initial-default"))
                defaulted_partition_sources.emplace(source_id, transform);
        }
    }
    for (const auto & file : analyzed_files)
    {
        for (const auto & [source_id, transform] : defaulted_partition_sources)
        {
            if (!file.bounds_by_field_id.contains(static_cast<Int32>(source_id)))
                throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "add_files: file {} lacks the column '{}', which is the source of a {} partition field and has an "
                    "`initial-default`: the partition value of the file would be NULL instead of derived from the default",
                    file.registration_path, field_id_to_column_path.at(source_id), transform);
        }
    }

    /// Keep only the metrics that the table properties ask for.
    {
        Poco::JSON::Object::Ptr properties;
        if (metadata->has(Iceberg::f_properties) && !metadata->isNull(Iceberg::f_properties))
            properties = metadata->getObject(Iceberg::f_properties);
        auto metrics_mode = [&](Int64 field_id) -> String
        {
            if (!properties)
                return "truncate(16)";
            auto column = field_id_to_column_path.find(field_id);
            if (column != field_id_to_column_path.end())
            {
                const String key = "write.metadata.metrics.column." + column->second;
                if (properties->has(key))
                    return Poco::toLower(properties->getValue<String>(key));
            }
            if (properties->has("write.metadata.metrics.default"))
                return Poco::toLower(properties->getValue<String>("write.metadata.metrics.default"));
            return "truncate(16)";
        };
        auto filter_counts = [&](std::vector<std::pair<Int32, Int64>> & values)
        {
            std::erase_if(values, [&](const auto & entry) { return metrics_mode(entry.first) == "none"; });
        };
        /// The width N of `truncate(N)`; the mode is a table property, so a malformed one is an error.
        auto truncate_width = [&](const String & mode) -> std::optional<size_t>
        {
            if (!mode.starts_with("truncate(") || !mode.ends_with(')'))
                return std::nullopt;
            size_t width = 0;
            const char * begin = mode.data() + strlen("truncate(");
            const char * end = mode.data() + mode.size() - 1;
            auto [ptr, ec] = std::from_chars(begin, end, width);
            if (ec != std::errc() || ptr != end || width == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "add_files: unsupported metrics mode '{}' in the table properties", mode);
            return width;
        };
        auto filter_bounds = [&](std::vector<std::pair<Int32, String>> & values, bool is_upper)
        {
            std::erase_if(values, [&](auto & entry)
            {
                const String mode = metrics_mode(entry.first);
                if (mode == "none" || mode == "counts")
                    return true;
                const auto width = truncate_width(mode);
                const auto type_it = iceberg_type_by_field_id.find(entry.first);
                if (!width || type_it == iceberg_type_by_field_id.end() || type_it->second != "string")
                    return false;
                auto truncated = truncateStringBound(entry.second, *width, is_upper);
                if (!truncated)
                    return true;
                entry.second = std::move(*truncated);
                return false;
            });
        };
        for (auto & file : analyzed_files)
        {
            auto & columns = file.stats.columns;
            filter_counts(columns.column_sizes);
            filter_counts(columns.value_counts);
            filter_counts(columns.null_value_counts);
            filter_counts(columns.nan_value_counts);
            filter_bounds(columns.lower_bounds, /* is_upper */ false);
            filter_bounds(columns.upper_bounds, /* is_upper */ true);
        }
    }

    /// Derive (and validate) the partition tuple of every file, then group files by tuple.
    struct PartitionGroup
    {
        std::vector<String> partition_columns;
        std::vector<Field> partition_values;
        DataTypes partition_types;
        std::vector<size_t> file_indices;
    };
    std::map<String, PartitionGroup> groups;
    for (size_t i = 0; i < analyzed_files.size(); ++i)
    {
        std::vector<Field> tuple;
        std::vector<String> names;
        DataTypes types;
        for (const auto & spec_field_var : *spec_fields)
        {
            auto field_value = derivePartitionField(
                spec_field_var.extract<Poco::JSON::Object::Ptr>(), analyzed_files[i], source_columns, iceberg_type_by_field_id);
            names.push_back(field_value.column_name);
            tuple.push_back(field_value.value);
            types.push_back(field_value.type);
        }
        String key = partitionKeyToString(tuple);
        auto [it, inserted] = groups.try_emplace(key);
        if (inserted)
        {
            it->second.partition_columns = names;
            it->second.partition_values = tuple;
            it->second.partition_types = types;
        }
        it->second.file_indices.push_back(i);
    }

    /// Duplicate detection against the current snapshot and inside the input set.
    if (check_duplicate_files)
    {
        std::unordered_set<String> seen;
        for (const auto & file : analyzed_files)
        {
            if (!seen.insert(resolver.storageIdentity(IcebergPathFromMetadata::deserialize(file.registration_path))).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "add_files: file '{}' is listed twice in the input", file.registration_path);
        }
    }

    /// Repeated on every retry: a concurrent commit may have registered the same files.
    auto check_files_not_registered = [&]()
    {
        if (!check_duplicate_files)
            return;
        /// The walk over the snapshot is inside the interval that the lease protects, and may be long on a large table.
        auto live_files = listLiveDataFiles(metadata, resolver, object_storage, format_settings, [&] { cleanup_lease.renew(); });
        for (const auto & file : analyzed_files)
        {
            if (live_files.contains(resolver.storageIdentity(IcebergPathFromMetadata::deserialize(file.registration_path))))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "add_files: file '{}' is already registered in the current snapshot", file.registration_path);
        }
    };
    check_files_not_registered();

    /// Commit: one manifest per partition tuple, one manifest list, one append snapshot.
    AddFilesResult result;
    result.partitions_touched = static_cast<Int64>(groups.size());

    Int64 total_files = 0;
    Int64 total_rows = 0;
    Int64 total_bytes = 0;
    for (const auto & file : analyzed_files)
    {
        ++total_files;
        addFooterCount(total_rows, file.stats.record_count, "row count", file.registration_path);
        addFooterCount(total_bytes, file.stats.file_size_in_bytes, "size", file.registration_path);
    }

    size_t retry = 0;
    static constexpr size_t max_retries = 100;
    while (true)
    {
        auto metadata_info = filename_generator.generateMetadataPathWithInfo();
        auto hint_path = filename_generator.generateVersionHint();

        Int64 parent_snapshot = -1;
        if (metadata->has(Iceberg::f_current_snapshot_id) && !metadata->isNull(Iceberg::f_current_snapshot_id))
            parent_snapshot = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);

        auto [new_snapshot, manifest_list_path] = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateNextMetadata(
            filename_generator, metadata_info.path, parent_snapshot,
            total_files, total_rows, total_bytes, static_cast<Int64>(groups.size()),
            /* added_delete_files */ 0, /* num_deleted_rows */ 0);
        const auto storage_manifest_list_name = resolver.resolve(manifest_list_path);

        /// The manifest entries name the snapshot, so every attempt writes its own manifests.
        std::vector<IcebergPathFromMetadata> manifest_paths;

        bool commit_outcome_unknown = false;
        bool committed = false;

        auto cleanup = [&]
        {
            for (const auto & manifest_path : manifest_paths)
                object_storage->removeObjectIfExists(StoredObject(resolver.resolve(manifest_path)));
            object_storage->removeObjectIfExists(StoredObject(storage_manifest_list_name));
        };

        try
        {
            Snapshot snapshot(metadata, new_snapshot, manifest_list_path);

            /// Write one manifest per partition tuple.
            for (const auto & [key, group] : groups)
            {
                cleanup_lease.renew();
                Manifest manifest(
                    filename_generator.generateManifestEntryName(),
                    FileContentType::DATA,
                    /// Explicit, because after a conflict the default spec may differ from the one the manifests were written with.
                    ManifestPartitioning{
                        .spec_id = partition_spec_id,
                        .spec = partition_spec,
                        .columns = group.partition_columns,
                        .types = group.partition_types},
                    write_format,
                    shared_sample_block,
                    /* with_partition_summary */ !group.partition_types.empty());

                for (size_t idx : group.file_indices)
                {
                    const auto & file = analyzed_files[idx];
                    manifest.addEntry(ManifestEntry{
                        .path = IcebergPathFromMetadata::deserialize(file.registration_path),
                        .record_count = static_cast<UInt64>(file.stats.record_count),
                        .file_size_in_bytes = static_cast<UInt64>(file.stats.file_size_in_bytes),
                        .partition_value = group.partition_values,
                        .statistics = file.stats.columns});
                }

                /// Tracked before the write, so that `cleanup` removes a partially written manifest.
                manifest_paths.push_back(manifest.getPath());
                manifest.writeToObjectStorage(object_storage, resolver, metadata, new_snapshot, context->getWriteSettings());
                snapshot.addManifest(manifest);
            }

            snapshot.carryOverParentManifests();
            snapshot.writeManifestListToObjectStorage(object_storage, resolver, context);

            updateDefaultNameMapping(metadata, lookupSchema(metadata, original_schema_id));

            /// Once `remove_orphan_files` can ignore the lease, it may delete the registered files after the commit.
            cleanup_lease.renew();
            if (!commitMetadataFile(
                    resolver,
                    metadata_info,
                    hint_path,
                    metadata,
                    new_snapshot,
                    base_catalog_metadata_location,
                    catalog,
                    storage_id,
                    /* create_version_hint */ data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint],
                    [&]
                    {
                        const auto latest = getLatestMetadataFileAndVersionWithCatalog(
                            object_storage, catalog, storage_id.getTableName(), persistent_components.table_path, data_lake_settings,
                            persistent_components.metadata_cache, context, log.get(), persistent_components.table_uuid,
                            persistent_components.metadata_compression_method, /* ignore_metadata_pointer_overrides */ true);
                        return getMetadataJSONObject(
                            latest.path, object_storage, nullptr, context, log, latest.compression_method, std::nullopt);
                    },
                    {.lose_request = FailPoints::iceberg_add_files_lose_metadata_commit_request,
                     .lose_response = FailPoints::iceberg_add_files_lose_metadata_commit_response},
                    "add_files",
                    commit_outcome_unknown,
                    object_storage,
                    context,
                    log))
            {
                /// A concurrent commit won: rebase on it and try again.
                cleanup();
                if (++retry >= max_retries)
                    throw Exception(ErrorCodes::LIMIT_EXCEEDED, "add_files: too many metadata conflicts, giving up");

                read_latest_metadata();
                if (metadata->getValue<Int64>(Iceberg::f_current_schema_id) != original_schema_id)
                    throw Exception(ErrorCodes::METADATA_MISMATCH, "Table schema changed during add_files; restart the command");
                if (metadata->getValue<Int64>(Iceberg::f_default_spec_id) != partition_spec_id)
                    throw Exception(ErrorCodes::METADATA_MISMATCH, "Table partition spec changed during add_files; restart the command");
                /// The name mapping that the files without field ids are read with, and the metrics modes, were checked
                /// against the properties of the first attempt.
                if (stringify_table_properties() != original_table_properties)
                    throw Exception(ErrorCodes::METADATA_MISMATCH, "Table properties changed during add_files; restart the command");
                check_files_not_registered();
                continue;
            }
            committed = true;

            persistent_components.invalidateMetadataCache();
        }
        catch (...)
        {
            /// The snapshot that references the files is published, or may be.
            if (!committed && !commit_outcome_unknown)
                cleanup();
            /// A write that was not confirmed may still land: until it can no longer, `remove_orphan_files` must not
            /// delete the files that it would publish, so the marker that excludes it stays until it expires.
            if (!committed && commit_outcome_unknown)
                cleanup_lease.keepMarker();
            throw;
        }

        result.files_registered = total_files;
        result.rows_registered = total_rows;
        result.bytes_registered = total_bytes;
        result.manifests_written = static_cast<Int64>(manifest_paths.size());
        return result;
    }
}

Pipe executeAddFiles(
    const ASTPtr & args,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_components,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & storage_id)
{
    auto parsed = makeSchema().parse(args);
    std::vector<String> paths = parsePathsArgument(parsed.get("paths"));
    bool check_duplicates = parsed.getAs<UInt64>("check_duplicate_files") != 0;
    bool allow_missing = parsed.getAs<UInt64>("allow_missing_columns") != 0;

    /// Held from reading the files to the commit, so that `remove_orphan_files` cannot delete them in between.
    auto cleanup_lock = acquireOrphanCleanupLock(persistent_components.table_path, /* exclusive */ false, context);
    /// The same exclusion against `remove_orphan_files` on other servers.
    OrphanCleanupLease cleanup_lease(object_storage, persistent_components.table_path, OrphanCleanupLease::Kind::ADD_FILES, context);
    auto result = addFiles(
        paths, check_duplicates, allow_missing,
        context, object_storage, data_lake_settings, persistent_components,
        write_format, catalog, storage_id, cleanup_lease);

    return resultToPipe(result);
}

}
}

#endif
