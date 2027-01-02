#include <Storages/ObjectStorage/DataLakes/DeltaLake/ProtocolAndMetadata.h>

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Common/Exception.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace DeltaLake
{

namespace
{

constexpr Int64 MAX_SUPPORTED_READER_VERSION = 3;
constexpr Int64 READER_VERSION_WITH_COLUMN_MAPPING = 2;
constexpr Int64 READER_VERSION_WITH_FEATURES = 3;
constexpr Int64 WRITER_VERSION_WITH_CHANGE_DATA_FEED = 4;
constexpr Int64 WRITER_VERSION_WITH_FEATURES = 7;

constexpr auto PHYSICAL_NAME_KEY = "delta.columnMapping.physicalName";
constexpr auto FIELD_ID_KEY = "delta.columnMapping.id";

/// The features which change what a reader does. A table can be read only if all of its reader features are known.
const std::unordered_set<std::string_view> supported_reader_features = {
    "columnMapping",
    "deletionVectors",
    "timestampNtz",
    "typeWidening",
    "typeWidening-preview",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "variantType",
    "variantType-preview",
    "variantShredding-preview",
};

/// The features which are both reader and writer features.
const std::unordered_set<std::string_view> reader_writer_features = {
    "catalogManaged",
    "catalogOwned-preview",
    "columnMapping",
    "deletionVectors",
    "timestampNtz",
    "typeWidening",
    "typeWidening-preview",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "variantType",
    "variantType-preview",
    "variantShredding-preview",
};

/// A field of a struct, or the element of an array, or the key or the value of a map.
struct FieldDescription
{
    std::string name;
    /// The type is `type_holder[type_key]`: the name of a primitive type or the object of a complex type.
    Poco::JSON::Object::Ptr type_holder;
    std::string type_key;
    bool nullable = false;
    /// Empty without column mapping, and for the children of arrays and maps, which have no names in the data files.
    std::string physical_name;
};

/// Converts the schema like `getTableSchemaFromSnapshot` does it from the schema visitor of delta-kernel-rs:
/// the same types, the same keys and values of the map of physical names.
class SchemaParser
{
public:
    SchemaParser(const DB::Names & partition_columns_, bool use_physical_names_)
        : partition_columns(partition_columns_.begin(), partition_columns_.end())
        , use_physical_names(use_physical_names_)
    {
    }

    DB::NamesAndTypesList parseStructFields(
        const Poco::JSON::Array::Ptr & fields,
        const std::string & parent_logical_path,
        const std::string & parent_physical_path,
        const std::string & parent_writer_path)
    {
        if (!fields)
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "A struct in the schema of the Delta Lake table has no fields");

        DB::NamesAndTypesList result;
        for (size_t i = 0; i < fields->size(); ++i)
        {
            const auto field = fields->getObject(static_cast<unsigned>(i));
            if (!field || !field->has("name") || !field->has("type"))
                throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "A field in the schema of the Delta Lake table has no name or type");

            FieldDescription description;
            description.name = field->getValue<std::string>("name");
            description.type_holder = field;
            description.type_key = "type";
            description.nullable = !field->has("nullable") || field->getValue<bool>("nullable");
            /// The annotations of column mapping must agree with its mode: a data file is read by the logical names
            /// of the columns or by their physical names, and the wrong choice reads the columns as missing.
            const auto metadata = field->has("metadata") && field->isObject("metadata") ? field->getObject("metadata") : nullptr;
            const bool has_physical_name = metadata && metadata->has(PHYSICAL_NAME_KEY);
            if (use_physical_names)
            {
                if (!has_physical_name || !metadata->get(PHYSICAL_NAME_KEY).isString())
                    throw DB::Exception(
                        DB::ErrorCodes::INCORRECT_DATA,
                        "Column mapping is enabled, but the field `{}` has no annotation `{}` with a string",
                        description.name, PHYSICAL_NAME_KEY);
                if (!metadata->has(FIELD_ID_KEY) || !metadata->get(FIELD_ID_KEY).isNumeric())
                    throw DB::Exception(
                        DB::ErrorCodes::INCORRECT_DATA,
                        "Column mapping is enabled, but the field `{}` has no annotation `{}` with a number",
                        description.name, FIELD_ID_KEY);
                description.physical_name = metadata->getValue<std::string>(PHYSICAL_NAME_KEY);
            }
            else if (has_physical_name)
            {
                throw DB::Exception(
                    DB::ErrorCodes::INCORRECT_DATA,
                    "Column mapping is not enabled, but the field `{}` has the annotation `{}`",
                    description.name, PHYSICAL_NAME_KEY);
            }

            auto type = parseField(description, parent_logical_path, parent_physical_path, parent_writer_path, description.name);
            result.emplace_back(description.name, std::move(type));
        }
        return result;
    }

    DB::NameToNameMap physical_names_map;
    std::unordered_set<String> timestamp_ntz_paths;
    /// A Delta field name may contain a dot, so two leaves can flatten to one writer path: a path
    /// that a Delta `timestamp` leaf also takes is ambiguous and keeps the default annotation.
    std::unordered_set<String> timestamp_writer_paths;

private:
    DB::DataTypePtr parseField(
        const FieldDescription & field,
        const std::string & parent_logical_path,
        const std::string & parent_physical_path,
        const std::string & parent_writer_path,
        const std::string & writer_component)
    {
        const std::string field_writer_path = parent_writer_path.empty() ? writer_component : parent_writer_path + "." + writer_component;

        DB::DataTypePtr type;
        bool is_timestamp = false;
        bool is_timestamp_ntz = false;

        if (field.type_holder->isObject(field.type_key))
        {
            const auto type_object = field.type_holder->getObject(field.type_key);
            const auto kind = type_object->getValue<std::string>("type");

            /// The full paths of this field, so that the children at any depth have the complete paths.
            const std::string field_logical_path = appendToLogicalPath(parent_logical_path, field.name);
            const std::string field_physical_path = (!field.physical_name.empty() && !parent_physical_path.empty())
                ? parent_physical_path + "." + field.physical_name
                : field.physical_name;

            if (kind == "struct")
            {
                auto children
                    = parseStructFields(type_object->getArray("fields"), field_logical_path, field_physical_path, field_writer_path);
                type = DB::make_intrusive<DB::DataTypeTuple>(children.getTypes(), children.getNames());
            }
            else if (kind == "array")
            {
                FieldDescription element;
                element.name = "array_element";
                element.type_holder = type_object;
                element.type_key = "elementType";
                element.nullable = !type_object->has("containsNull") || type_object->getValue<bool>("containsNull");
                type = DB::make_intrusive<DB::DataTypeArray>(
                    parseField(element, field_logical_path, field_physical_path, field_writer_path, "element"));
            }
            else if (kind == "map")
            {
                FieldDescription key;
                key.name = "map_key";
                key.type_holder = type_object;
                key.type_key = "keyType";
                key.nullable = false;

                FieldDescription value;
                value.name = "map_value";
                value.type_holder = type_object;
                value.type_key = "valueType";
                value.nullable = !type_object->has("valueContainsNull") || type_object->getValue<bool>("valueContainsNull");

                auto key_type = parseField(key, field_logical_path, field_physical_path, field_writer_path, "key");
                auto value_type = parseField(value, field_logical_path, field_physical_path, field_writer_path, "value");
                type = DB::make_intrusive<DB::DataTypeMap>(key_type, value_type);
            }
            else
            {
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED, "Column {} has unsupported complex data type: {}", field.name, kind);
            }
        }
        else
        {
            type = parsePrimitiveType(field.type_holder->getValue<std::string>(field.type_key), field.name, is_timestamp, is_timestamp_ntz);
            if (field.nullable)
                type = DB::make_intrusive<DB::DataTypeNullable>(type);
        }

        /// A partition column is top-level and never written to a data file, so it takes no writer path.
        const bool in_data_file = !parent_writer_path.empty() || !partition_columns.contains(field.name);
        if (in_data_file && is_timestamp_ntz)
            timestamp_ntz_paths.insert(field_writer_path);
        else if (in_data_file && is_timestamp)
            timestamp_writer_paths.insert(field_writer_path);

        if (!field.physical_name.empty())
        {
            physical_names_map.emplace(
                appendToLogicalPath(parent_logical_path, field.name),
                parent_physical_path.empty() ? field.physical_name : parent_physical_path + "." + field.physical_name);
        }

        return type;
    }

    static DB::DataTypePtr parsePrimitiveType(std::string type_name, const std::string & field_name, bool & is_timestamp, bool & is_timestamp_ntz)
    {
        boost::algorithm::trim(type_name);

        if (type_name == "string" || type_name == "binary")
            return DB::make_intrusive<DB::DataTypeString>();
        if (type_name == "long")
            return DB::make_intrusive<DB::DataTypeInt64>();
        if (type_name == "integer")
            return DB::make_intrusive<DB::DataTypeInt32>();
        if (type_name == "short")
            return DB::make_intrusive<DB::DataTypeInt16>();
        if (type_name == "byte")
            return DB::make_intrusive<DB::DataTypeInt8>();
        if (type_name == "float")
            return DB::make_intrusive<DB::DataTypeFloat32>();
        if (type_name == "double")
            return DB::make_intrusive<DB::DataTypeFloat64>();
        if (type_name == "boolean")
            return DB::DataTypeFactory::instance().get("Bool");
        if (type_name == "date")
            return DB::make_intrusive<DB::DataTypeDate32>();
        if (type_name == "timestamp")
        {
            is_timestamp = true;
            return DB::make_intrusive<DB::DataTypeDateTime64>(6);
        }
        if (type_name == "timestamp_ntz")
        {
            is_timestamp_ntz = true;
            return DB::make_intrusive<DB::DataTypeDateTime64>(6, "UTC");
        }
        if (type_name == "variant")
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Unsupported Variant data type: {}", field_name);

        if (type_name.starts_with("decimal"))
        {
            UInt32 precision = 10;
            UInt32 scale = 0;
            std::string_view arguments = std::string_view(type_name).substr(strlen("decimal"));
            if (!arguments.empty())
            {
                const auto comma = arguments.find(',');
                if (arguments.front() != '(' || arguments.back() != ')' || comma == std::string_view::npos)
                    throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid data type of the column {}: {}", field_name, type_name);

                std::string precision_str(arguments.substr(1, comma - 1));
                std::string scale_str(arguments.substr(comma + 1, arguments.size() - comma - 2));
                boost::algorithm::trim(precision_str);
                boost::algorithm::trim(scale_str);
                if (!DB::tryParse(precision, precision_str) || !DB::tryParse(scale, scale_str))
                    throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid data type of the column {}: {}", field_name, type_name);
            }
            return DB::createDecimal<DB::DataTypeDecimal>(precision, scale);
        }

        throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Column {} has unsupported data type: {}", field_name, type_name);
    }

    const std::unordered_set<std::string> partition_columns;
    const bool use_physical_names;
};

}

void Protocol::validate() const
{
    auto throw_invalid = [](const std::string & reason)
    {
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA, "Invalid protocol action in the transaction log of the Delta Lake table: {}", reason);
    };

    if (min_reader_version < 1)
        throw_invalid(fmt::format("the reader version must be at least 1, got {}", min_reader_version));
    if (min_writer_version < 1)
        throw_invalid(fmt::format("the writer version must be at least 1, got {}", min_writer_version));

    /// What a newer version changes for a reader is not known, not even how the schema is to be understood.
    if (min_reader_version > MAX_SUPPORTED_READER_VERSION)
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "The Delta Lake table requires the reader version {}, and the latest supported version is {}",
            min_reader_version, MAX_SUPPORTED_READER_VERSION);

    if (min_reader_version == READER_VERSION_WITH_FEATURES && !has_reader_features)
        throw_invalid(fmt::format("reader features must be present when the reader version is {}", READER_VERSION_WITH_FEATURES));
    if (min_writer_version == WRITER_VERSION_WITH_FEATURES && !has_writer_features)
        throw_invalid(fmt::format("writer features must be present when the writer version is {}", WRITER_VERSION_WITH_FEATURES));

    if (min_reader_version != READER_VERSION_WITH_FEATURES && !reader_features.empty())
        throw_invalid(fmt::format("reader features must not be present when the reader version is not {}", READER_VERSION_WITH_FEATURES));
    if (min_writer_version != WRITER_VERSION_WITH_FEATURES && !writer_features.empty())
        throw_invalid(fmt::format("writer features must not be present when the writer version is not {}", WRITER_VERSION_WITH_FEATURES));

    /// A feature that changes what a reader does also changes what a writer does, so it is in both lists.
    for (const auto & feature : reader_features)
    {
        if (!hasWriterFeature(feature))
            throw_invalid(fmt::format("the reader feature `{}` is not listed in the writer features", feature));
    }
    for (const auto & feature : writer_features)
    {
        if (!reader_writer_features.contains(feature))
            continue;
        const bool is_readable = min_reader_version == READER_VERSION_WITH_FEATURES
            ? hasReaderFeature(feature)
            : (feature == "columnMapping" && min_reader_version == READER_VERSION_WITH_COLUMN_MAPPING);
        if (!is_readable)
            throw_invalid(fmt::format("the writer feature `{}` is not listed in the reader features", feature));
    }
}

void Protocol::checkSupportedForRead() const
{
    if (min_reader_version > MAX_SUPPORTED_READER_VERSION)
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "The Delta Lake table requires the reader version {}, and the latest supported version is {}",
            min_reader_version, MAX_SUPPORTED_READER_VERSION);

    if (min_reader_version == READER_VERSION_WITH_FEATURES)
    {
        for (const auto & feature : reader_features)
        {
            if (!supported_reader_features.contains(feature))
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED, "The Delta Lake table requires the reader feature `{}`, which is not supported", feature);
        }
    }
}

bool Protocol::hasReaderFeature(std::string_view feature) const
{
    return std::find(reader_features.begin(), reader_features.end(), feature) != reader_features.end();
}

bool Protocol::hasWriterFeature(std::string_view feature) const
{
    return std::find(writer_features.begin(), writer_features.end(), feature) != writer_features.end();
}

bool Metadata::isPropertyEnabled(const std::string & name) const
{
    const auto it = configuration.find(name);
    return it != configuration.end() && boost::iequals(it->second, "true");
}

bool isColumnMappingEnabled(const Protocol & protocol, const Metadata & metadata)
{
    /// The property is only for the protocols with the feature.
    const bool is_supported = protocol.min_reader_version == READER_VERSION_WITH_COLUMN_MAPPING
        || (protocol.min_reader_version == READER_VERSION_WITH_FEATURES && protocol.hasReaderFeature("columnMapping"));
    if (!is_supported)
        return false;

    const auto it = metadata.configuration.find("delta.columnMapping.mode");
    return it != metadata.configuration.end() && (it->second == "name" || it->second == "id");
}

bool isChangeDataFeedEnabled(const Protocol & protocol, const Metadata & metadata)
{
    const bool is_supported = protocol.min_writer_version >= WRITER_VERSION_WITH_FEATURES
        ? protocol.hasWriterFeature("changeDataFeed")
        : protocol.min_writer_version >= WRITER_VERSION_WITH_CHANGE_DATA_FEED;
    return is_supported && metadata.isPropertyEnabled("delta.enableChangeDataFeed");
}

bool isInCommitTimestampEnabled(const Protocol & protocol, const Metadata & metadata)
{
    return protocol.min_writer_version >= WRITER_VERSION_WITH_FEATURES && protocol.hasWriterFeature("inCommitTimestamp")
        && metadata.isPropertyEnabled("delta.enableInCommitTimestamps");
}

TableSchema parseTableSchema(const Protocol & protocol, const Metadata & metadata)
{
    TableSchema result;
    result.partition_columns = metadata.partition_columns;

    if (metadata.schema_string.empty())
        throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "The metadata of the Delta Lake table has no schema");

    SchemaParser parser(metadata.partition_columns, isColumnMappingEnabled(protocol, metadata));
    try
    {
        Poco::JSON::Parser json_parser;
        const auto schema = json_parser.parse(metadata.schema_string).extract<Poco::JSON::Object::Ptr>();
        if (!schema)
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "The schema of the Delta Lake table is not an object");

        result.raw_fields = schema->getArray("fields");
        result.table_schema = parser.parseStructFields(result.raw_fields, "", "", "");
    }
    catch (const DB::Exception &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Cannot parse the schema of the Delta Lake table: {}", e.displayText());
    }

    for (const auto & path : parser.timestamp_writer_paths)
        parser.timestamp_ntz_paths.erase(path);
    result.physical_names_map = std::move(parser.physical_names_map);
    result.timestamp_ntz_paths = std::move(parser.timestamp_ntz_paths);

    if (result.table_schema.empty())
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Table schema cannot be empty");

    const std::unordered_set<std::string> partition_columns(result.partition_columns.begin(), result.partition_columns.end());
    for (const auto & column_name : result.partition_columns)
    {
        if (!result.table_schema.tryGetByName(column_name))
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS, "Partition column {} is not present in the table schema", column_name);
    }

    for (const auto & [name, type] : result.table_schema)
    {
        if (partition_columns.contains(name))
            continue;

        /// A column without a physical name under column mapping (its annotation is empty) cannot be read:
        /// it is reported when the data files are listed, and the schema of the table can still be seen.
        const auto logical_path = appendToLogicalPath({}, name);
        const auto physical_name = result.physical_names_map.empty()
            ? name
            : tryGetPhysicalName(logical_path, result.physical_names_map).value_or(name);
        result.read_schema.emplace_back(
            physical_name, replaceTypeNamesToPhysicalRecursively(type, logical_path, physical_name, result.physical_names_map));
    }

    return result;
}

}

#endif
