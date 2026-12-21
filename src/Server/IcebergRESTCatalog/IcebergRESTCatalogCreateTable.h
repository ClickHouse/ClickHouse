#pragma once

#include <base/types.h>

#include <Poco/JSON/Object.h>

#include <Common/MapWithMemoryTracking.h>

#include <map>
#include <optional>
#include <set>

namespace DB::IcebergRESTCatalog
{

/// Validates a table schema and sets its `type` to `struct`. Returns its field ids.
std::set<Int64> validateSchema(Poco::JSON::Object::Ptr schema);

enum class SchemaColumnKind : uint8_t
{
    StructField,
    ListElement,
    MapKey,
    MapValue,
};

/// A column of a schema: struct field, list element, map key, or map value.
struct SchemaColumn
{
    SchemaColumnKind kind = SchemaColumnKind::StructField;
    /// Full name. For example, `a.b` for column `b` of struct `a`.
    String name;
    /// Primitive type name. For a nested type: `struct`, `list` or `map`.
    String type;
    /// Text of whole type, with nested columns. Same as `type` for a primitive type.
    String full_type;
    bool is_primitive = true;
    bool required = false;
    /// Field id of column that contains this one. Empty for a top-level column.
    std::optional<Int64> parent_id;
};

using SchemaColumns = MapWithMemoryTracking<Int64, SchemaColumn>;

/// Returns all columns of a valid schema by field id, including nested ones.
SchemaColumns getSchemaColumns(const Poco::JSON::Object & schema);

/// Validates fields of a partition spec against columns of a valid schema. A field can have no `field-id`.
void validatePartitionSpec(const Poco::JSON::Object & spec, const Poco::JSON::Object & schema);

/// Iceberg stores a partition field id as a 32-bit integer.
void checkPartitionFieldId(Int64 field_id);

/// Validates fields of a sort order against columns of a valid schema.
void validateSortOrder(const Poco::JSON::Object & order, const Poco::JSON::Object & schema);

/// Builds the `metadata.json` of a new table from a CreateTableRequest. Throws `BAD_ARGUMENTS` for an invalid request.
/// `partition_spec` and `write_order` may be nullptr.
Poco::JSON::Object::Ptr buildInitialTableMetadata(
    const String & uuid,
    const String & location,
    Poco::JSON::Object::Ptr schema,
    Poco::JSON::Object::Ptr partition_spec,
    Poco::JSON::Object::Ptr write_order,
    std::map<String, String> properties);

}
