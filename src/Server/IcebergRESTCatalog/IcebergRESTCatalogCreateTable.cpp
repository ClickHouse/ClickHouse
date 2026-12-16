#include <Server/IcebergRESTCatalog/IcebergRESTCatalogCreateTable.h>

#include "config.h"

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogJSON.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

#include <Poco/JSON/Array.h>
#include <Poco/String.h>

#include <algorithm>
#include <initializer_list>
#include <set>
#include <string_view>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace IcebergRESTCatalog
{

using namespace Iceberg;

namespace
{

/// Partition field ids start here by Iceberg convention. `last-partition-id` of a table without partition fields is one less.
constexpr Int64 PARTITION_FIELD_ID_START = 1000;

void collectFieldId(const Poco::JSON::Object & holder, const String & key, std::set<Int64> & ids)
{
    const auto id = getInteger(holder, key);
    if (!ids.insert(id).second)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate field id {} in schema", id);
}

void collectAndValidateNestedFields(const Poco::Dynamic::Var & type, std::set<Int64> & ids)
{
    if (type.isString())
    {
        /// Reuse type validation logic in IcebergSchemaProcessor.
        const auto & name = type.extract<String>();
        if (IcebergSchemaProcessor::getSimpleType(name)->onlyNull())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Iceberg type '{}' requires format-version 3, but only format-version 2 tables can be created", name);
        return;
    }

    if (type.type() != typeid(Poco::JSON::Object::Ptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A schema type must be a string or an object, got '{}'", type.toString());

    const auto & object = type.extract<Poco::JSON::Object::Ptr>();
    const auto kind = object->optValue<String>(f_type, "");
    if (kind == f_struct)
    {
        /// Validate the fields of the struct.
        for (const auto & field : *getArray(*object, f_fields))
        {
            if (field.type() != typeid(Poco::JSON::Object::Ptr))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every schema field must be an object");
            const auto & field_object = field.extract<Poco::JSON::Object::Ptr>();
            collectFieldId(*field_object, f_id, ids);

            /// Validate the struct field's name, required, and type.
            validateString(*field_object, f_name);
            validateBoolean(*field_object, f_required);

            /// Readers use `initial-default` for data files written before column. Format version 2 has no column defaults.
            /// TODO: with format version 3, allow defaults and keep `initial-default` of an existing column.
            for (const auto & key : {f_initial_default, f_write_default})
                if (!field_object->isNull(key))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Field '{}' has '{}', which requires format-version 3, but only format-version 2 is supported",
                        field_object->getValue<String>(f_name), key);

            /// Validate nested fields.
            collectAndValidateNestedFields(getValue(*field_object, f_type), ids);
        }
    }
    else if (kind == f_list)
    {
        /// Validate the list's element-id, element-required, and element.
        collectFieldId(*object, f_element_id, ids);
        validateBoolean(*object, f_element_required);
        collectAndValidateNestedFields(getValue(*object, f_element), ids);
    }
    else if (kind == f_map)
    {
        /// Validate key id and key type.
        collectFieldId(*object, f_key_id, ids);
        collectAndValidateNestedFields(getValue(*object, f_key), ids);

        /// Validate value id, nullability, and type.
        collectFieldId(*object, f_value_id, ids);
        validateBoolean(*object, f_value_required);
        collectAndValidateNestedFields(getValue(*object, f_value), ids);
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown nested type '{}' in schema", kind);
}

/// Returns true when a transform accepts a primitive type. Rules are from `canTransform` of Iceberg Java.
/// `transform_function` is name of ClickHouse function that implements transform. For example, `icebergDay` for `day` and `days`.
bool canTransform(const String & transform_function, const String & type)
{
    /// Type name without parameters. For example, `decimal` for `decimal(9,2)` and `fixed` for `fixed[16]`.
    const auto type_name = std::string_view(type).substr(0, type.find_first_of("(["));

    auto is_one_of = [&](std::initializer_list<std::string_view> names) { return std::ranges::contains(names, type_name); };
    const bool is_date = type_name == "date";
    const bool is_timestamp = is_one_of({"timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"});

    if (transform_function == "icebergYear" || transform_function == "icebergMonth" || transform_function == "icebergDay")
        return is_date || is_timestamp;
    if (transform_function == "icebergHour")
        return is_timestamp;
    if (transform_function == "icebergTruncate")
        return is_one_of({"int", "long", "decimal", "string", "binary"});
    if (transform_function == "icebergBucket")
        return is_date || is_timestamp || is_one_of({"int", "long", "decimal", "time", "string", "uuid", "fixed", "binary"});

    /// `identity` and `void` accept every primitive type.
    return true;
}

/// Returns name of ClickHouse function that implements a transform.
String getTransformFunction(const String & transform)
{
#if USE_AVRO
    const auto parsed = parseTransformAndArgument(transform);
    if (!parsed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown transform '{}'", transform);
    return parsed->transform_name;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot validate transform '{}': ClickHouse was built without Avro support", transform);
#endif
}

/// Adds columns inside nested type `type`. `parent_id` is field id of column that has this type.
void collectColumns(const Poco::JSON::Object & type, std::optional<Int64> parent_id, SchemaColumns & columns)
{
    const String name_prefix = parent_id ? columns.at(*parent_id).name + "." : "";

    /// Add one column, then columns inside it.
    auto add_column = [&](
        const Poco::JSON::Object & holder,
        SchemaColumnKind column_kind,
        const String & id_key,
        const String & type_key,
        const String & short_name,
        bool required)
    {
        const auto id = getInteger(holder, id_key);
        const auto [it, inserted] = columns.try_emplace(id);
        if (!inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate field id {} in schema", id);
        auto & column = it->second;
        column.kind = column_kind;
        column.name = name_prefix + short_name;
        column.required = required;
        column.parent_id = parent_id;
        column.is_primitive = !holder.isObject(type_key);

        if (column.is_primitive)
        {
            column.type = getString(holder, type_key);
            column.full_type = column.type;
        }
        else
        {
            const auto nested_type = getObject(holder, type_key);
            column.type = getString(*nested_type, f_type);
            column.full_type = toJSONString(*nested_type);
            collectColumns(*nested_type, id, columns);
        }
    };

    const auto kind = getString(type, f_type);
    if (kind == f_struct)
    {
        for (const auto & element : *getArray(type, f_fields))
        {
            const auto & field = *element.extract<Poco::JSON::Object::Ptr>();
            add_column(field, SchemaColumnKind::StructField, f_id, f_type, field.getValue<String>(f_name), field.getValue<bool>(f_required));
        }
    }
    else if (kind == f_list)
    {
        add_column(type, SchemaColumnKind::ListElement, f_element_id, f_element, "element", type.getValue<bool>(f_element_required));
    }
    else if (kind == f_map)
    {
        /// Map key is always required.
        add_column(type, SchemaColumnKind::MapKey, f_key_id, f_key, "key", true);
        add_column(type, SchemaColumnKind::MapValue, f_value_id, f_value, "value", type.getValue<bool>(f_value_required));
    }
}

/// Returns true when column, or a column that contains it, is a list element, map key or map value.
bool isInsideListOrMap(const SchemaColumns & columns, Int64 id)
{
    for (std::optional<Int64> current_id = id; current_id; current_id = columns.at(*current_id).parent_id)
    {
        if (columns.at(*current_id).kind != SchemaColumnKind::StructField)
            return true;
    }
    return false;
}

enum class SpecKind
{
    Partition,
    SortOrder,
};

void validateTransformAndSourceColumn(const Poco::JSON::Object & field, SpecKind kind, const SchemaColumns & columns)
{
    const auto transform = field.getValue<String>(f_transform);
    const auto transform_function = getTransformFunction(transform);
    const auto source_id = getInteger(field, f_source_id);
    const bool is_partition_field = kind == SpecKind::Partition;

    /// A `void` partition field is always null, so it needs no source column.
    if (is_partition_field && Poco::toLower(transform) == "void")
        return;

    const auto source = columns.find(source_id);
    if (source == columns.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown source-id {}", source_id);
    const auto & column = source->second;

    if (!column.is_primitive)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Source column '{}' must have a primitive type", column.name);

    if (!canTransform(transform_function, column.type))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Transform '{}' does not accept type '{}' of column '{}'", transform, column.type, column.name);

    /// A partition field has one value per row. A column inside a list or a map has many.
    if (is_partition_field && isInsideListOrMap(columns, source_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Source column '{}' of a partition field cannot be inside a list or a map", column.name);
}

void validatePartitionFieldName(const Poco::JSON::Object & field, const SchemaColumns & columns)
{
    const auto name = field.getValue<String>(f_name);

    /// Schema can drop source column of a `void` field. Such a field can have any name.
    const auto source_id = getInteger(field, f_source_id);
    if (!columns.contains(source_id))
        return;

    /// Readers show partition fields next to columns. So a field can share its name only with its source column.
    for (const auto & [column_id, column] : columns)
    {
        const bool is_source = column_id == source_id;
        if (column.name == name && !is_source)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition field name '{}' is name of a column that is not source of this field", name);
    }
}

void validateSortDirection(const Poco::JSON::Object & field)
{
    const auto direction = field.getValue<String>(f_direction);
    if (direction != "asc" && direction != "desc")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'direction' must be 'asc' or 'desc', got '{}'", direction);
    const auto null_order = field.getValue<String>(f_null_order);
    if (null_order != "nulls-first" && null_order != "nulls-last")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'null-order' must be 'nulls-first' or 'nulls-last', got '{}'", null_order);
}

/// Checks the members of every field for the given spec kind. `schema` is a valid schema.
std::vector<Poco::JSON::Object::Ptr> getAndValidateSpecFields(const Poco::JSON::Object & spec, SpecKind kind, const Poco::JSON::Object & schema)
{
    const auto required_field_members = kind == SpecKind::Partition
        ? std::vector<String>{f_name, f_transform}
        : std::vector<String>{f_transform, f_direction, f_null_order};

    const auto columns = getSchemaColumns(schema);

    SetWithMemoryTracking<String> partition_field_names;
    std::vector<Poco::JSON::Object::Ptr> fields;
    for (const auto & field : *getArray(spec, f_fields))
    {
        /// Get spec field.
        if (field.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every spec field must be an object");
        const auto & field_object = field.extract<Poco::JSON::Object::Ptr>();

        /// Validate all required field members.
        for (const auto & key : required_field_members)
            validateString(*field_object, key);

        validateTransformAndSourceColumn(*field_object, kind, columns);
        if (kind == SpecKind::Partition)
        {
            const auto name = field_object->getValue<String>(f_name);
            if (!partition_field_names.insert(name).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate partition field name '{}'", name);
            validatePartitionFieldName(*field_object, columns);
        }
        else
        {
            validateSortDirection(*field_object);
        }

        fields.push_back(field_object);
    }
    return fields;
}

/// Replaces a missing spec with an empty one.
void makeEmptySpecIfMissing(Poco::JSON::Object::Ptr & spec)
{
    if (!spec)
    {
        spec = new Poco::JSON::Object;
        spec->set(f_fields, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    }
}

/// Validates the first partition spec of a new table, marks it as spec 0, and assigns `field-id` 1000, 1001, etc.
/// Ignores any `field-id` sent by the client.
void prepareInitialPartitionSpec(Poco::JSON::Object::Ptr & spec, const Poco::JSON::Object & schema)
{
    makeEmptySpecIfMissing(spec);
    spec->set(f_spec_id, 0);
    Int64 field_id = PARTITION_FIELD_ID_START;
    for (auto & field : getAndValidateSpecFields(*spec, SpecKind::Partition, schema))
        field->set(f_field_id, field_id++);
}

/// Validates the first sort order of a new table and sets its `order-id`.
void prepareInitialSortOrder(Poco::JSON::Object::Ptr & order, const Poco::JSON::Object & schema)
{
    makeEmptySpecIfMissing(order);
    validateSortOrder(*order, schema);

    /// Per Iceberg spec, an unsorted order gets 0. Otherwise the first sorted order gets 1.
    const bool is_unsorted = getArray(*order, f_fields)->size() == 0;
    order->set(f_order_id, is_unsorted ? 0 : 1);
}

/// Returns the largest partition `field-id`, or 999 if the spec has no fields.
Int64 getLastPartitionId(const Poco::JSON::Object & spec)
{
    Int64 last_partition_id = PARTITION_FIELD_ID_START - 1;
    for (const auto & field : *getArray(spec, f_fields))
        last_partition_id = std::max(last_partition_id, getInteger(*field.extract<Poco::JSON::Object::Ptr>(), f_field_id));
    return last_partition_id;
}

}

std::set<Int64> validateSchema(Poco::JSON::Object::Ptr schema)
{
    if (!schema)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'schema' must be an object");
    if (schema->optValue<String>(f_type, f_struct) != f_struct)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'schema' must be a struct type");
    std::set<Int64> ids;
    collectAndValidateNestedFields(Poco::Dynamic::Var(schema), ids);
    schema->set(f_type, f_struct);
    if (auto violation = IcebergSchemaProcessor::findSchemaViolation(*schema, /*is_table_schema=*/ true))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid 'schema': {}", *violation);
    return ids;
}

SchemaColumns getSchemaColumns(const Poco::JSON::Object & schema)
{
    SchemaColumns columns;
    collectColumns(schema, /*parent_id=*/ {}, columns);
    return columns;
}

void validatePartitionSpec(const Poco::JSON::Object & spec, const Poco::JSON::Object & schema)
{
    /// A spec of an existing table keeps field ids of client, so they must be unique.
    SetWithMemoryTracking<Int64> field_ids;
    for (const auto & field : getAndValidateSpecFields(spec, SpecKind::Partition, schema))
    {
        const auto field_id = getOptionalInteger(*field, f_field_id);
        if (!field_id)
            continue;

        checkPartitionFieldId(*field_id);
        if (!field_ids.insert(*field_id).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate field-id {} in partition spec", *field_id);
    }
}

void checkPartitionFieldId(Int64 field_id)
{
    if (!std::in_range<Int32>(field_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition field-id {} is not a 32-bit integer", field_id);
}

void validateSortOrder(const Poco::JSON::Object & order, const Poco::JSON::Object & schema)
{
    getAndValidateSpecFields(order, SpecKind::SortOrder, schema);
}

/// Builds the metadata of a new table from the create-table request.
Poco::JSON::Object::Ptr buildInitialTableMetadata(
    const String & uuid,
    const String & location,
    Poco::JSON::Object::Ptr schema,
    Poco::JSON::Object::Ptr partition_spec,
    Poco::JSON::Object::Ptr write_order,
    std::map<String, String> properties)
{
    /// TODO: support format version 3.
    if (auto it = properties.find(f_format_version); it != properties.end())
    {
        if (it->second != "2")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only format-version 2 is supported, got '{}'", it->second);
        properties.erase(it);
    }

    const auto field_ids = validateSchema(schema);
    schema->set(f_schema_id, 0);
    prepareInitialPartitionSpec(partition_spec, *schema);
    prepareInitialSortOrder(write_order, *schema);

    const Int64 last_column_id = field_ids.empty() ? 0 : *field_ids.rbegin();
    const auto last_partition_id = getLastPartitionId(*partition_spec);
    const auto sort_order_id = write_order->getValue<Int64>(f_order_id);
    Poco::JSON::Object::Ptr properties_json = new Poco::JSON::Object;
    for (const auto & [key, value] : properties)
        properties_json->set(key, value);
    const auto now_ms = nowMs();

    /// Key order follows the Iceberg spec listing.
    Poco::JSON::Object::Ptr metadata = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
    metadata->set(f_format_version, 2);
    metadata->set(f_table_uuid, uuid);
    metadata->set(f_location, location);
    metadata->set(f_last_sequence_number, 0);
    metadata->set(f_last_updated_ms, now_ms);
    metadata->set(f_last_column_id, last_column_id);
    metadata->set(f_current_schema_id, 0);
    metadata->set(f_schemas, makeArray(schema));
    metadata->set(f_default_spec_id, 0);
    metadata->set(f_partition_specs, makeArray(partition_spec));
    metadata->set(f_last_partition_id, last_partition_id);
    metadata->set(f_default_sort_order_id, sort_order_id);
    metadata->set(f_sort_orders, makeArray(write_order));
    metadata->set(f_properties, properties_json);
    metadata->set(f_current_snapshot_id, -1);
    metadata->set(f_refs, Poco::JSON::Object::Ptr(new Poco::JSON::Object));
    metadata->set(f_snapshots, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    metadata->set(f_snapshot_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    metadata->set(f_metadata_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    metadata->set(f_statistics, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    metadata->set(f_partition_statistics, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    return metadata;
}

}

}
