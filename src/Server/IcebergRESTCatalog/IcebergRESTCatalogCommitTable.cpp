#include <Server/IcebergRESTCatalog/IcebergRESTCatalogCommitTable.h>

#include "config.h"

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogConstants.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogCreateTable.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogJSON.h>
#include <Server/IcebergRESTCatalog/IcebergRESTCatalogWarehouse.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

#include <Poco/String.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <expected>
#include <functional>
#include <optional>
#include <set>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace IcebergRESTCatalog
{

using namespace Iceberg;

/// TODO: add a fuzzer for the requirements and updates of a commit request.

/// Requirements.

namespace
{

using RequirementCheck = std::function<std::expected<void, String>(const Poco::JSON::Object & metadata, const Poco::JSON::Object & requirement)>;

/// Verify table does not yet exist.
std::expected<void, String> checkCreate(const Poco::JSON::Object &, const Poco::JSON::Object &)
{
    /// `handleUpdateTable` checks requirements only against an existing table.
    return std::unexpected("Table already exists");
}

/// Verify table has expected UUID.
std::expected<void, String> checkTableUuid(const Poco::JSON::Object & metadata, const Poco::JSON::Object & requirement)
{
    const auto expected = getString(requirement, f_uuid);
    const auto actual = getString(metadata, f_table_uuid);
    if (expected != actual)
        return std::unexpected(fmt::format("Table uuid is {}, expected {}", actual, expected));
    return {};
}

/// Verify given ref has expected snapshot ID.
std::expected<void, String> checkRefSnapshotId(const Poco::JSON::Object & metadata, const Poco::JSON::Object & requirement)
{
    /// Get expected ref. Missing or null means it expects no existing ref.
    const auto ref = getString(requirement, f_ref);
    const auto expected = getOptionalInteger(requirement, f_metadata_snapshot_id);

    /// Get actual ref, if exists.
    std::optional<Int64> actual;
    const auto refs = metadata.getObject(f_refs);
    if (refs && refs->has(ref))
        actual = getInteger(*getObject(*refs, ref), f_metadata_snapshot_id);

    /// Compare.
    if (expected != actual)
        return std::unexpected(fmt::format(
            "Ref '{}' points to snapshot {}, expected {}",
            ref,
            actual ? toString(*actual) : "none",
            expected ? toString(*expected) : "none"));
    return {};
}

/// Compares one integer of the requirement with one integer of the metadata.
std::expected<void, String> checkInteger(
    const Poco::JSON::Object & metadata, const Poco::JSON::Object & requirement, const String & requirement_key, const String & metadata_key)
{
    const auto expected = getInteger(requirement, requirement_key);
    const auto actual = getInteger(metadata, metadata_key);
    if (expected != actual)
        return std::unexpected(fmt::format("{} is {}, expected {}", metadata_key, actual, expected));
    return {};
}

const std::unordered_map<String, RequirementCheck> REQUIREMENT_CHECKS = {
    {f_assert_create, checkCreate},
    {f_assert_table_uuid, checkTableUuid},
    {f_assert_ref_snapshot_id, checkRefSnapshotId},
    {f_assert_current_schema_id,
     [](const auto & metadata, const auto & requirement) { return checkInteger(metadata, requirement, f_current_schema_id, f_current_schema_id); }},
    {f_assert_last_assigned_field_id,
     [](const auto & metadata, const auto & requirement) { return checkInteger(metadata, requirement, f_last_assigned_field_id, f_last_column_id); }},
    {f_assert_last_assigned_partition_id,
     [](const auto & metadata, const auto & requirement) { return checkInteger(metadata, requirement, f_last_assigned_partition_id, f_last_partition_id); }},
    {f_assert_default_spec_id,
     [](const auto & metadata, const auto & requirement) { return checkInteger(metadata, requirement, f_default_spec_id, f_default_spec_id); }},
    {f_assert_default_sort_order_id,
     [](const auto & metadata, const auto & requirement) { return checkInteger(metadata, requirement, f_default_sort_order_id, f_default_sort_order_id); }},
};

}

bool isCreateCommit(const Poco::JSON::Array & requirements)
{
    size_t assert_create_count = 0;
    for (const auto & requirement : requirements)
    {
        if (!requirements.isObject(requirement))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every requirement must be an object");
        if (getString(*requirement.extract<Poco::JSON::Object::Ptr>(), f_type) == f_assert_create)
            ++assert_create_count;
    }
    if (assert_create_count && assert_create_count != requirements.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A create commit cannot have requirements other than 'assert-create'");
    return assert_create_count;
}

std::expected<void, String> checkTableRequirements(const Poco::JSON::Object & metadata, const Poco::JSON::Array & requirements)
{
    for (const auto & requirement : requirements)
    {
        if (!requirements.isObject(requirement))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every requirement must be an object");
        const auto & requirement_object = requirement.extract<Poco::JSON::Object::Ptr>();

        const auto type = getString(*requirement_object, f_type);
        const auto it = REQUIREMENT_CHECKS.find(type);
        if (it == REQUIREMENT_CHECKS.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown requirement type '{}'", type);

        if (auto result = it->second(metadata, *requirement_object); !result)
            return result;
    }
    return {};
}

/// Updates.

namespace
{

/// Applies updates of one commit to table metadata, in place.
/// Ids of schemas, partition specs or sort orders that this commit added.
struct AddedIds
{
    SetWithMemoryTracking<Int64> all;

    /// A `set-*` update with id `-1` refers to this id. For example, `set-current-schema` with `schema-id: -1`.
    std::optional<Int64> last;

    void add(Int64 id)
    {
        all.insert(id);
        last = id;
    }

    /// An `add-*` update repeats element `id` of table. It becomes last added only if this commit added it.
    void setLastIfAdded(Int64 id)
    {
        last = all.contains(id) ? std::optional(id) : std::nullopt;
    }
};

class TableUpdater
{
public:
    explicit TableUpdater(const Poco::JSON::Object::Ptr & metadata_) : metadata(metadata_) {}

    void apply(const Poco::JSON::Array & updates);

private:
    void addSnapshot(const Poco::JSON::Object & update);
    void setSnapshotRef(const Poco::JSON::Object & update);
    void removeSnapshotRef(const Poco::JSON::Object & update);
    void removeSnapshots(const Poco::JSON::Object & update);
    void setProperties(const Poco::JSON::Object & update);
    void removeProperties(const Poco::JSON::Object & update);
    void addSchema(const Poco::JSON::Object & update);
    void setCurrentSchema(const Poco::JSON::Object & update);
    void addSpec(const Poco::JSON::Object & update);
    void setDefaultSpec(const Poco::JSON::Object & update);
    void addSortOrder(const Poco::JSON::Object & update);
    void setDefaultSortOrder(const Poco::JSON::Object & update);

    Poco::JSON::Object::Ptr metadata;

    AddedIds added_schemas;
    AddedIds added_specs;
    AddedIds added_sort_orders;
};

/// A list of table metadata whose elements have ids. Table uses one of them now.
/// For example, `schemas` with `schema-id`, where `current-schema-id` is id of schema in use.
struct MetadataList
{
    String array_key;
    String id_key;
    String current_id_key;
    std::string_view element_name;
};

const MetadataList SNAPSHOTS{f_snapshots, f_metadata_snapshot_id, f_current_snapshot_id, "snapshot"};
const MetadataList SCHEMAS{f_schemas, f_schema_id, f_current_schema_id, "schema"};
const MetadataList PARTITION_SPECS{f_partition_specs, f_spec_id, f_default_spec_id, "partition spec"};
const MetadataList SORT_ORDERS{f_sort_orders, f_order_id, f_default_sort_order_id, "sort order"};

/// Returns element of `list` with this `id`, or nullptr.
Poco::JSON::Object::Ptr findElement(const Poco::JSON::Object & metadata, const MetadataList & list, Int64 id)
{
    for (const auto & element : *getArray(metadata, list.array_key))
    {
        const auto & object = element.extract<Poco::JSON::Object::Ptr>();
        if (getInteger(*object, list.id_key) == id)
            return object;
    }
    return nullptr;
}

/// Returns element of `list` that table uses now. For example, schema whose `schema-id` is `current-schema-id`.
Poco::JSON::Object::Ptr getCurrentElement(const Poco::JSON::Object & metadata, const MetadataList & list)
{
    const auto current_id = getInteger(metadata, list.current_id_key);
    if (const auto element = findElement(metadata, list, current_id))
        return element;
    throw Exception(ErrorCodes::INCORRECT_DATA, "Table metadata has no {} with '{}' {}", list.element_name, list.id_key, current_id);
}

/// Returns element of `list` that a `set-*` update selects by `id`. `-1` means element that this commit added last.
Poco::JSON::Object::Ptr selectElement(
    const Poco::JSON::Object & metadata, const MetadataList & list, Int64 id, const std::optional<Int64> & last_added_id)
{
    if (id == -1)
    {
        if (!last_added_id)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot select last added {}: commit adds no {}", list.element_name, list.element_name);
        id = *last_added_id;
    }

    if (const auto element = findElement(metadata, list, id))
        return element;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot select {} {}: it does not exist", list.element_name, id);
}

using ElementPredicate = std::function<bool(const Poco::JSON::Object & element)>;

/// Returns id of element of `list` that `is_equal` accepts, if table has one.
std::optional<Int64> findEqualElementId(const Poco::JSON::Object & metadata, const MetadataList & list, const ElementPredicate & is_equal)
{
    for (const auto & element : *getArray(metadata, list.array_key))
    {
        const auto & object = element.extract<Poco::JSON::Object::Ptr>();
        if (is_equal(*object))
            return getInteger(*object, list.id_key);
    }
    return {};
}

/// Returns id for a new element of `list`: highest id plus one.
Int64 getNextElementId(const Poco::JSON::Object & metadata, const MetadataList & list)
{
    Int64 max_id = -1;
    for (const auto & element : *getArray(metadata, list.array_key))
        max_id = std::max(max_id, getInteger(*element.extract<Poco::JSON::Object::Ptr>(), list.id_key));

    /// Readers accept only 32-bit ids.
    const Int64 next_id = max_id + 1;
    if (!std::in_range<Int32>(next_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Next '{}' {} is not a 32-bit integer", list.id_key, next_id);
    return next_id;
}

/// Checks every field of a partition spec or sort order has its source column in `column_ids`.
void checkSourceColumnsExist(const Poco::JSON::Object & spec, const std::set<Int64> & column_ids, const String & spec_name)
{
    for (const auto & element : *getArray(spec, f_fields))
    {
        const auto & field = element.extract<Poco::JSON::Object::Ptr>();

        /// A `void` transform always gives null, so it needs no source column.
        if (Poco::toLower(getString(*field, f_transform)) == "void")
            continue;

        const auto source_id = getInteger(*field, f_source_id);
        if (!column_ids.contains(source_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Current schema has no column with field id {}, but {} uses it", source_id, spec_name);
    }
}

/// Checks current schema has every source column of default partition spec and default sort order.
void checkSourceColumns(const Poco::JSON::Object & metadata)
{
    const auto schema = getCurrentElement(metadata, SCHEMAS);
    const auto partition_spec = getCurrentElement(metadata, PARTITION_SPECS);
    const auto sort_order = getCurrentElement(metadata, SORT_ORDERS);

    const auto column_ids = validateSchema(schema);
    checkSourceColumnsExist(*partition_spec, column_ids, "default partition spec");
    checkSourceColumnsExist(*sort_order, column_ids, "default sort order");
}

/// Validates a column that current schema does not have.
void validateNewColumn(Int64 id, const SchemaColumn & column, const SchemaColumns & current_columns)
{
    const bool is_inside_current_column = column.parent_id && current_columns.contains(*column.parent_id);

    /// Data files store list elements, map keys and map values by field id, so these keep their field ids.
    /// Only a struct can get a new column.
    if (is_inside_current_column && column.kind != SchemaColumnKind::StructField)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot change field id of list element, map key or map value of column with field id {} to {}", *column.parent_id, id);

    /// Column must be optional, because existing rows read it as null.
    /// Inside a new nested column it can be required. Existing rows read whole nested column as null.
    /// TODO: with format version 3, allow a required column that has `initial-default`.
    const bool is_top_level = !column.parent_id;
    if (column.required && (is_top_level || is_inside_current_column))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "New column with field id {} must be optional", id);
}

/// Validates a column that current schema already has.
void validateExistingColumn(Int64 id, const SchemaColumn & current_column, const SchemaColumn & new_column)
{
    /// Column must keep its type or get a wider type, for example `int` to `long`.
    /// A `struct`, `list` or `map` must stay a `struct`, `list` or `map`.
    if (!IcebergSchemaProcessor::allowPrimitiveTypeConversion(current_column.type, new_column.type))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot change type of column with field id {} from '{}' to '{}'", id, current_column.type, new_column.type);

    /// Data files store a nested column inside its parent, so a column cannot move to another parent.
    if (new_column.parent_id != current_column.parent_id)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot move column with field id {} to another parent column", id);

    /// Data files store map keys and map values by field id, so a map cannot swap them.
    if (new_column.kind != current_column.kind)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot swap map key and map value with field id {}", id);

    if (new_column.required && !current_column.required)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot change column with field id {} from optional to required", id);

    /// Readers do not convert map keys of data files, so a map key keeps its whole type.
    /// Parsed JSON objects keep members sorted, so equal types give equal text.
    if (current_column.kind == SchemaColumnKind::MapKey && new_column.full_type != current_column.full_type)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot change type of map key with field id {}", id);
}

/// Validates that data files written with current schema stay readable with new schema.
/// Data files store values by field id, so a field id always means same column.
/// `is_stored` is true when table already has `new_schema`, and commit selects it by its id.
void validateSchemaEvolution(const Poco::JSON::Object & metadata, const Poco::JSON::Object & new_schema, bool is_stored)
{
    const auto current_columns = getSchemaColumns(*getCurrentElement(metadata, SCHEMAS));
    const auto new_columns = getSchemaColumns(new_schema);
    const auto last_column_id = getInteger(metadata, f_last_column_id);

    VectorWithMemoryTracking<SchemaColumns> stored_schemas;
    if (is_stored)
    {
        for (const auto & schema : *getArray(metadata, f_schemas))
            stored_schemas.push_back(getSchemaColumns(*schema.extract<Poco::JSON::Object::Ptr>()));
    }

    for (const auto & [id, new_column] : new_columns)
    {
        const auto current = current_columns.find(id);
        if (current != current_columns.end())
        {
            validateExistingColumn(id, current->second, new_column);
            continue;
        }

        /// Field id of a new schema must be new. Lower ids belonged to earlier columns, and data files can still have their values.
        if (!is_stored && id <= last_column_id)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Field id {} of a new column must be greater than last-column-id {}", id, last_column_id);

        validateNewColumn(id, new_column, current_columns);

        /// A stored schema already owns its field ids, and `last-column-id` covers them.
        /// Data files can have this column as any stored schema describes it, so it must be compatible with each of them.
        for (const auto & stored_columns : stored_schemas)
        {
            const auto stored = stored_columns.find(id);
            if (stored != stored_columns.end())
                validateExistingColumn(id, stored->second, new_column);
        }
    }
}

/// Text of a schema without its id. Catalog assigns schema ids, so two schemas are equal when their content is equal.
/// Parsed JSON objects keep members sorted, so equal content gives equal text.
String getSchemaContent(const Poco::JSON::Object & schema)
{
    Poco::JSON::Object schema_without_id(schema);
    schema_without_id.remove(f_schema_id);
    return toJSONString(schema_without_id);
}

void validateSnapshot(const Poco::JSON::Object & snapshot)
{
    validateInteger(snapshot, f_metadata_snapshot_id);
    validateInteger(snapshot, f_metadata_sequence_number);
    validateInteger(snapshot, f_timestamp_ms);
    validateString(snapshot, f_manifest_list);
    validateOptionalInteger(snapshot, f_schema_id);
    validateOptionalInteger(snapshot, f_parent_snapshot_id);

    const auto summary = getObject(snapshot, f_summary);
    validateString(*summary, f_operation);
    for (const auto & [key, value] : *summary)
    {
        if (!value.isString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Summary value '{}' must be a string", key);
    }
}

void TableUpdater::addSnapshot(const Poco::JSON::Object & update)
{
    const auto new_snapshot = getObject(update, f_snapshot);
    validateSnapshot(*new_snapshot);

    /// Check the snapshot is indeed new.
    const auto new_snapshot_id = getInteger(*new_snapshot, f_metadata_snapshot_id);
    if (findElement(*metadata, SNAPSHOTS, new_snapshot_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot {} already exists", new_snapshot_id);

    /// A stale sequence number means another commit landed since the client read the metadata, possibly on another ref.
    /// The handler maps `METADATA_MISMATCH` to a 409 response, so the client reloads the metadata and retries.
    const auto new_sequence_number = getInteger(*new_snapshot, f_metadata_sequence_number);
    const auto last_sequence_number = getInteger(*metadata, f_last_sequence_number);
    if (new_sequence_number <= last_sequence_number)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH, "Snapshot sequence number {} must be greater than {}", new_sequence_number, last_sequence_number);

    /// Add snapshot.
    getArray(*metadata, f_snapshots)->add(new_snapshot);
    metadata->set(f_last_sequence_number, new_sequence_number);
}

void TableUpdater::setSnapshotRef(const Poco::JSON::Object & update)
{
    /// Get ref to update.
    const auto ref_name = getString(update, f_ref_name);
    const auto type = getString(update, f_type);
    if (type != f_branch && type != f_tag)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Ref type must be 'branch' or 'tag', got '{}'", type);

    /// Iceberg requires main to be a branch. Writers append to it.
    if (ref_name == f_main && type != f_branch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Ref 'main' must be a branch, got '{}'", type);

    /// Get new snapshot-id for ref.
    const auto snapshot_id = getInteger(update, f_metadata_snapshot_id);
    const auto snapshot = findElement(*metadata, SNAPSHOTS, snapshot_id);
    if (!snapshot)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot set ref '{}': snapshot {} does not exist", ref_name, snapshot_id);

    /// Create ref. Set type, snapshot id, and retention settings.
    Poco::JSON::Object::Ptr ref = new Poco::JSON::Object;
    ref->set(f_type, type);
    ref->set(f_metadata_snapshot_id, snapshot_id);

    /// Retention settings are positive integers. Snapshot retention applies to branches only.
    for (const auto * key : {f_ref_max_ref_age_ms, f_ref_max_snapshot_age_ms, f_ref_min_snapshots_to_keep})
    {
        const auto value = getOptionalInteger(update, key);
        if (!value)
            continue;
        if (*value <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' must be greater than 0, got {}", key, *value);
        if (type == f_tag && key != f_ref_max_ref_age_ms)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' is not allowed on a tag", key);
        ref->set(key, *value);
    }

    /// Add ref to metadata.
    getObject(*metadata, f_refs)->set(ref_name, ref);

    /// If ref is main, update current_snapshot_id.
    if (ref_name == f_main)
        metadata->set(f_current_snapshot_id, snapshot_id);
}

void TableUpdater::removeSnapshotRef(const Poco::JSON::Object & update)
{
    const auto ref_name = getString(update, f_ref_name);
    getObject(*metadata, f_refs)->remove(ref_name);
    if (ref_name == f_main)
        metadata->set(f_current_snapshot_id, -1);
}

void TableUpdater::removeSnapshots(const Poco::JSON::Object & update)
{
    /// Parse snapshots to remove.
    SetWithMemoryTracking<Int64> ids_to_remove;
    for (const auto & id : *getArray(update, f_snapshot_ids))
    {
        if (!id.isInteger())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every element of '{}' must be an integer", f_snapshot_ids);
        ids_to_remove.insert(id.convert<Int64>());
    }

    /// Refs keep their snapshots. A client that expires a ref removes it first, in same commit.
    for (const auto & [ref_name, ref] : *getObject(*metadata, f_refs))
    {
        const auto snapshot_id = getInteger(*ref.extract<Poco::JSON::Object::Ptr>(), f_metadata_snapshot_id);
        if (ids_to_remove.contains(snapshot_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot remove snapshot {}: ref '{}' points to it", snapshot_id, ref_name);
    }

    /// Remove snapshots.
    VectorWithMemoryTracking<Int64> removed_ids;
    Poco::JSON::Array::Ptr kept_snapshots = new Poco::JSON::Array;
    for (const auto & snapshot : *getArray(*metadata, f_snapshots))
    {
        const auto snapshot_id = getInteger(*snapshot.extract<Poco::JSON::Object::Ptr>(), f_metadata_snapshot_id);
        if (ids_to_remove.contains(snapshot_id))
            removed_ids.push_back(snapshot_id);
        else
            kept_snapshots->add(snapshot);
    }
    metadata->set(f_snapshots, kept_snapshots);

    /// Remove history up to the last removed snapshot. A gap in snapshot-log would make time travel pick a wrong snapshot.
    const auto snapshot_log = getArray(*metadata, f_snapshot_log);
    Poco::JSON::Array::Ptr kept_snapshot_log = new Poco::JSON::Array;
    for (const auto & entry : *snapshot_log)
    {
        if (ids_to_remove.contains(getInteger(*entry.extract<Poco::JSON::Object::Ptr>(), f_metadata_snapshot_id)))
            kept_snapshot_log->clear();
        else
            kept_snapshot_log->add(entry);
    }
    const auto removed_log_entries = snapshot_log->size() - kept_snapshot_log->size();
    metadata->set(f_snapshot_log, kept_snapshot_log);

    /// Commit can still be rejected after this point.
    LOG_DEBUG(
        getLogger("IcebergRESTCatalogCommitTable"),
        "Removing snapshots [{}] and {} snapshot-log entries from table with uuid {}",
        fmt::join(removed_ids, ", "),
        removed_log_entries,
        getString(*metadata, f_table_uuid));

    /// TODO: remove statistics files of removed snapshots, once `set-statistics` is supported.
}

void TableUpdater::setProperties(const Poco::JSON::Object & update)
{
    const auto updates = getObject(update, f_updates);
    auto properties = getObject(*metadata, f_properties);
    for (const auto & [key, value] : *updates)
        properties->set(key, value.convert<String>());
}

void TableUpdater::removeProperties(const Poco::JSON::Object & update)
{
    const auto removals = getArray(update, f_removals);
    auto properties = getObject(*metadata, f_properties);
    for (const auto & key : *removals)
        properties->remove(key.convert<String>());
}

void TableUpdater::addSchema(const Poco::JSON::Object & update)
{
    /// Validate new schema.
    auto new_schema = getObject(update, f_schema);
    const auto field_ids = validateSchema(new_schema);
    const auto new_schema_content = getSchemaContent(*new_schema);

    /// Table already has a schema with same content, so there is nothing to add.
    auto is_equal = [&](const Poco::JSON::Object & schema) { return getSchemaContent(schema) == new_schema_content; };
    if (const auto existing_schema_id = findEqualElementId(*metadata, SCHEMAS, is_equal))
    {
        /// A later `set-current-schema` with `-1` refers to this schema only if this commit added it. Iceberg Java does this too.
        added_schemas.setLastIfAdded(*existing_schema_id);
        return;
    }

    validateSchemaEvolution(*metadata, *new_schema, /*is_stored=*/ false);

    const auto new_schema_id = getNextElementId(*metadata, SCHEMAS);
    new_schema->set(f_schema_id, new_schema_id);
    getArray(*metadata, f_schemas)->add(new_schema);
    added_schemas.add(new_schema_id);

    /// Field ids of dropped columns are never reused, so `last-column-id` never decreases.
    const Int64 highest_field_id = field_ids.empty() ? 0 : *field_ids.rbegin();
    metadata->set(f_last_column_id, std::max(getInteger(*metadata, f_last_column_id), highest_field_id));
}

void TableUpdater::setCurrentSchema(const Poco::JSON::Object & update)
{
    const auto selected_schema = selectElement(*metadata, SCHEMAS, getInteger(update, f_schema_id), added_schemas.last);
    const auto schema_id = getInteger(*selected_schema, f_schema_id);

    /// `addSchema` validated schema added in this commit. An older schema can be incompatible with current one.
    /// For example, it has a required column that is optional now, and data files have nulls in it.
    if (schema_id != added_schemas.last)
        validateSchemaEvolution(*metadata, *selected_schema, /*is_stored=*/ true);

    metadata->set(f_current_schema_id, schema_id);
}

/// Transform names are case-insensitive.
bool hasSameSourceAndTransform(const Poco::JSON::Object & left, const Poco::JSON::Object & right)
{
    return getInteger(left, f_source_id) == getInteger(right, f_source_id)
        && Poco::toLower(getString(left, f_transform)) == Poco::toLower(getString(right, f_transform));
}

/// `field-id` is not part of comparison.
bool isSamePartitionField(const Poco::JSON::Object & left, const Poco::JSON::Object & right)
{
    return hasSameSourceAndTransform(left, right) && getString(left, f_name) == getString(right, f_name);
}

bool isSameSortField(const Poco::JSON::Object & left, const Poco::JSON::Object & right)
{
    return hasSameSourceAndTransform(left, right)
        && getString(left, f_direction) == getString(right, f_direction)
        && getString(left, f_null_order) == getString(right, f_null_order);
}

using FieldComparator = std::function<bool(const Poco::JSON::Object & left, const Poco::JSON::Object & right)>;

/// Compares fields of two partition specs or two sort orders, position by position.
bool haveSameFields(const Poco::JSON::Object & left, const Poco::JSON::Object & right, const FieldComparator & is_same_field)
{
    const auto left_fields = getArray(left, f_fields);
    const auto right_fields = getArray(right, f_fields);
    if (left_fields->size() != right_fields->size())
        return false;

    for (unsigned i = 0; i < left_fields->size(); ++i)
    {
        if (!is_same_field(*left_fields->getObject(i), *right_fields->getObject(i)))
            return false;
    }
    return true;
}

/// A partition field id has same source column and transform in all specs. Manifests store partition values by field id.
/// Checks field ids of `new_spec` against `existing_spec`.
void checkReusedPartitionFieldIds(const Poco::JSON::Object & existing_spec, const Poco::JSON::Object & new_spec)
{
    for (const auto & existing : *getArray(existing_spec, f_fields))
    {
        const auto & existing_field = *existing.extract<Poco::JSON::Object::Ptr>();
        for (const auto & added : *getArray(new_spec, f_fields))
        {
            const auto & new_field = *added.extract<Poco::JSON::Object::Ptr>();
            const auto field_id = getInteger(existing_field, f_field_id);
            const bool has_same_id = getOptionalInteger(new_field, f_field_id) == field_id;
            if (has_same_id && !hasSameSourceAndTransform(new_field, existing_field))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Partition field id {} already belongs to transform '{}' of column with field id {}",
                    field_id, getString(existing_field, f_transform), getInteger(existing_field, f_source_id));
        }
    }
}

/// Gives next free id to each field of `spec` without `field-id`. Returns new `last-partition-id`.
/// TODO: with format version 1, field ids must be 1000, 1001, etc.
Int64 assignPartitionFieldIds(Poco::JSON::Object & spec, Int64 last_partition_id)
{
    const auto fields = getArray(spec, f_fields);
    for (const auto & field : *fields)
    {
        if (const auto field_id = getOptionalInteger(*field.extract<Poco::JSON::Object::Ptr>(), f_field_id))
            last_partition_id = std::max(last_partition_id, *field_id);
    }
    for (const auto & field : *fields)
    {
        auto field_object = field.extract<Poco::JSON::Object::Ptr>();
        if (!getOptionalInteger(*field_object, f_field_id))
            field_object->set(f_field_id, ++last_partition_id);
    }

    checkPartitionFieldId(last_partition_id);
    return last_partition_id;
}

void TableUpdater::addSpec(const Poco::JSON::Object & update)
{
    auto new_spec = getObject(update, f_spec);
    validatePartitionSpec(*new_spec, *getCurrentElement(*metadata, SCHEMAS));

    auto has_same_fields = [&](const Poco::JSON::Object & spec) { return haveSameFields(spec, *new_spec, isSamePartitionField); };
    if (const auto existing_spec_id = findEqualElementId(*metadata, PARTITION_SPECS, has_same_fields))
    {
        /// Table already has this spec. Nothing to add.
        /// A later `set-default-spec` with `-1` selects it only if this commit added it. Iceberg Java does this too.
        added_specs.setLastIfAdded(*existing_spec_id);
        return;
    }

    /// A field id from an older spec keeps its source column and transform.
    auto specs = getArray(*metadata, f_partition_specs);
    for (const auto & spec : *specs)
        checkReusedPartitionFieldIds(*spec.extract<Poco::JSON::Object::Ptr>(), *new_spec);

    /// `last-partition-id` never decreases, so ids of dropped fields stay unused.
    const auto last_partition_id = assignPartitionFieldIds(*new_spec, getInteger(*metadata, f_last_partition_id));
    metadata->set(f_last_partition_id, last_partition_id);

    const auto new_spec_id = getNextElementId(*metadata, PARTITION_SPECS);
    new_spec->set(f_spec_id, new_spec_id);
    specs->add(new_spec);
    added_specs.add(new_spec_id);
}

void TableUpdater::setDefaultSpec(const Poco::JSON::Object & update)
{
    const auto spec = selectElement(*metadata, PARTITION_SPECS, getInteger(update, f_spec_id), added_specs.last);
    metadata->set(f_default_spec_id, getInteger(*spec, f_spec_id));
}

void TableUpdater::addSortOrder(const Poco::JSON::Object & update)
{
    auto new_order = getObject(update, f_sort_order);
    validateSortOrder(*new_order, *getCurrentElement(*metadata, SCHEMAS));

    auto has_same_fields = [&](const Poco::JSON::Object & order) { return haveSameFields(order, *new_order, isSameSortField); };
    if (const auto existing_order_id = findEqualElementId(*metadata, SORT_ORDERS, has_same_fields))
    {
        /// Table already has this sort order. Nothing to add.
        /// A later `set-default-sort-order` with `-1` selects it only if this commit added it. Iceberg Java does this too.
        added_sort_orders.setLastIfAdded(*existing_order_id);
        return;
    }

    /// Order id 0 is reserved for unsorted order. A sorted order gets next free id, starting from 1.
    const bool is_unsorted = getArray(*new_order, f_fields)->size() == 0;
    const Int64 new_order_id = is_unsorted ? 0 : std::max<Int64>(getNextElementId(*metadata, SORT_ORDERS), 1);
    new_order->set(f_order_id, new_order_id);
    getArray(*metadata, f_sort_orders)->add(new_order);
    added_sort_orders.add(new_order_id);
}

void TableUpdater::setDefaultSortOrder(const Poco::JSON::Object & update)
{
    const auto order = selectElement(*metadata, SORT_ORDERS, getInteger(update, f_update_sort_order_id), added_sort_orders.last);
    metadata->set(f_default_sort_order_id, getInteger(*order, f_order_id));
}

/// TODO: Support more updates.
const std::set<String> UNSUPPORTED_UPDATE_ACTIONS = {
    f_assign_uuid, f_upgrade_format_version,
    f_set_location, f_set_statistics, f_remove_statistics, f_set_partition_statistics, f_remove_partition_statistics,
    f_remove_partition_specs, f_remove_schemas, f_add_encryption_key, f_remove_encryption_key,
};

const std::set<String> STRUCTURE_UPDATE_ACTIONS = {
    f_add_schema, f_set_current_schema, f_add_spec, f_set_default_spec, f_add_sort_order, f_set_default_sort_order,
};

/// Record the new current snapshot in snapshot-log.
void appendSnapshotLog(Poco::JSON::Object & metadata, Int64 previous_current_snapshot_id)
{
    /// One entry per commit, because readers never saw the intermediate states.
    const auto current_snapshot_id = getInteger(metadata, f_current_snapshot_id);
    if (current_snapshot_id == previous_current_snapshot_id || current_snapshot_id == -1)
        return;

    /// The log records when main moved, which is now. The snapshot itself may be old, for example on a rollback.
    Poco::JSON::Object::Ptr entry = new Poco::JSON::Object;
    entry->set(f_metadata_snapshot_id, current_snapshot_id);
    entry->set(f_timestamp_ms, getInteger(metadata, f_last_updated_ms));
    getArray(metadata, f_snapshot_log)->add(entry);
}

/// Record the previous metadata in metadata-log.
void appendMetadataLog(Poco::JSON::Object & metadata, const String & previous_metadata_location, Int64 previous_last_updated_ms)
{
    Poco::JSON::Object::Ptr entry = new Poco::JSON::Object;
    entry->set(f_metadata_file, previous_metadata_location);
    entry->set(f_timestamp_ms, previous_last_updated_ms);

    auto metadata_log = getArray(metadata, f_metadata_log);
    metadata_log->add(entry);

    const auto properties = getObject(metadata, f_properties);
    const auto max_entries = properties->optValue<size_t>("write.metadata.previous-versions-max", 100);
    size_t removed = 0;
    while (metadata_log->size() > max_entries)
    {
        metadata_log->remove(0);
        ++removed;
    }
    if (removed > 0)
        LOG_TRACE(getLogger("IcebergRESTCatalogCommitTable"), "Removed {} oldest entries from metadata-log, keeping {}", removed, max_entries);
}

Poco::JSON::Object::Ptr getUpdateObject(const Poco::Dynamic::Var & update)
{
    if (update.type() != typeid(Poco::JSON::Object::Ptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every update must be an object");
    return update.extract<Poco::JSON::Object::Ptr>();
}

void TableUpdater::apply(const Poco::JSON::Array & updates)
{
    for (const auto & update : updates)
    {
        const auto update_object = getUpdateObject(update);
        const auto action = getString(*update_object, f_action);

        if (action == f_add_snapshot)
            addSnapshot(*update_object);
        else if (action == f_set_snapshot_ref)
            setSnapshotRef(*update_object);
        else if (action == f_remove_snapshot_ref)
            removeSnapshotRef(*update_object);
        else if (action == f_remove_snapshots)
            removeSnapshots(*update_object);
        else if (action == f_set_properties)
            setProperties(*update_object);
        else if (action == f_remove_properties)
            removeProperties(*update_object);
        else if (action == f_add_schema)
            addSchema(*update_object);
        else if (action == f_set_current_schema)
            setCurrentSchema(*update_object);
        else if (action == f_add_spec)
            addSpec(*update_object);
        else if (action == f_set_default_spec)
            setDefaultSpec(*update_object);
        else if (action == f_add_sort_order)
            addSortOrder(*update_object);
        else if (action == f_set_default_sort_order)
            setDefaultSortOrder(*update_object);
        else if (UNSUPPORTED_UPDATE_ACTIONS.contains(action))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Update '{}' is not supported", action);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown update action '{}'", action);
    }

    /// Check once after all updates, as Iceberg Java does.
    checkSourceColumns(*metadata);
}

void checkSetsMostRecent(const Poco::JSON::Object & update, const String & key)
{
    /// A create commit sends `add-schema`, then `set-current-schema` with `schema-id: -1`. `-1` means the schema added in this commit.
    /// `buildInitialTableMetadata` already makes the added schema, spec and sort order current. So `-1` is the only value this accepts.
    if (getInteger(update, key) != -1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "In a create commit, '{}' must be -1", key);
}

void setOnce(Poco::JSON::Object::Ptr & target, Poco::JSON::Object::Ptr value, const String & action)
{
    if (target)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "A create commit with more than one '{}' is not supported", action);
    target = value;
}

}

bool hasStructureUpdates(const Poco::JSON::Array & updates)
{
    for (const auto & update : updates)
    {
        const auto action = getString(*getUpdateObject(update), f_action);
        if (STRUCTURE_UPDATE_ACTIONS.contains(action))
            return true;
    }
    return false;
}

void fillOptionalTableMetadataFields(Poco::JSON::Object & metadata)
{
    if (!getOptionalObject(metadata, f_properties))
        metadata.set(f_properties, Poco::JSON::Object::Ptr(new Poco::JSON::Object));

    for (const auto * key : {f_snapshots, f_snapshot_log, f_metadata_log})
    {
        if (!metadata.has(key) || metadata.isNull(key))
            metadata.set(key, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    }

    /// An empty table has no current snapshot. This catalog writes it as -1.
    const auto current_snapshot_id = getOptionalInteger(metadata, f_current_snapshot_id).value_or(-1);
    metadata.set(f_current_snapshot_id, current_snapshot_id);

    /// Metadata without refs has one implicit ref. It is branch main at current snapshot.
    if (!getOptionalObject(metadata, f_refs))
    {
        Poco::JSON::Object::Ptr refs = new Poco::JSON::Object;
        if (current_snapshot_id != -1)
        {
            Poco::JSON::Object::Ptr main = new Poco::JSON::Object;
            main->set(f_type, f_branch);
            main->set(f_metadata_snapshot_id, current_snapshot_id);
            refs->set(f_main, main);
        }
        metadata.set(f_refs, refs);
    }
}

void applyTableUpdatesToJSON(Poco::JSON::Object::Ptr metadata, const Poco::JSON::Array & updates, const String & current_metadata_location)
{
    /// Read before the updates, which change the metadata in place.
    const auto previous_last_updated_ms = getInteger(*metadata, f_last_updated_ms);
    const auto previous_current_snapshot_id = getInteger(*metadata, f_current_snapshot_id);
    /// The commit time. Never earlier than the previous commit, because clocks differ between catalog servers.
    metadata->set(f_last_updated_ms, std::max(nowMs(), previous_last_updated_ms + 1));

    TableUpdater(metadata).apply(updates);

    appendSnapshotLog(*metadata, previous_current_snapshot_id);
    appendMetadataLog(*metadata, current_metadata_location, previous_last_updated_ms);
}

Poco::JSON::Object::Ptr buildMetadataFromStagedCreateCommit(const Poco::JSON::Array & updates)
{
    String uuid;
    String location;
    Poco::JSON::Object::Ptr schema;
    Poco::JSON::Object::Ptr partition_spec;
    Poco::JSON::Object::Ptr write_order;
    Poco::JSON::Array other_updates;

    /// Collect the updates that describe the table.
    for (const auto & update : updates)
    {
        const auto update_object = getUpdateObject(update);
        const auto action = getString(*update_object, f_action);
        if (action == f_assign_uuid)
        {
            uuid = getString(*update_object, f_uuid);
            UUID parsed;
            if (!tryParse(parsed, uuid))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' is not a valid uuid", uuid);
            uuid = toString(parsed);
        }
        else if (action == f_upgrade_format_version)
        {
            /// The client sends the format version it wants for the new table.
            /// `buildInitialTableMetadata` always builds version 2 metadata, so only version 2 is accepted.
            /// TODO: support format versions 1 and 3. Both need changes in `addSnapshot`.
            const auto format_version = getInteger(*update_object, f_format_version);
            if (format_version != 2)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only format-version 2 is supported, got {}", format_version);
        }
        else if (action == f_add_schema)
            setOnce(schema, getObject(*update_object, f_schema), action);
        else if (action == f_add_spec)
            setOnce(partition_spec, getObject(*update_object, f_spec), action);
        else if (action == f_add_sort_order)
            setOnce(write_order, getObject(*update_object, f_sort_order), action);
        else if (action == f_set_current_schema)
            checkSetsMostRecent(*update_object, f_schema_id);
        else if (action == f_set_default_spec)
            checkSetsMostRecent(*update_object, f_spec_id);
        else if (action == f_set_default_sort_order)
            checkSetsMostRecent(*update_object, f_update_sort_order_id);
        else if (action == f_set_location)
            location = stripTrailingSlashes(getString(*update_object, f_location));
        else
            other_updates.add(update);
    }

    if (uuid.empty() || location.empty() || !schema)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A create commit must assign a uuid, set a location and add a schema");

    /// Partition field ids start at 1000 again, as in the staged response. So the client and the catalog agree on them.
    auto metadata = buildInitialTableMetadata(uuid, location, schema, partition_spec, write_order, /*properties*/ {});
    TableUpdater(metadata).apply(other_updates);
    /// The commit may also write data and move `main` to a new snapshot. Record that in `snapshot-log`.
    /// Before the commit, the table had no snapshot, so the previous snapshot id is `-1`.
    appendSnapshotLog(*metadata, -1);
    return metadata;
}

String tableLocationFromMetadataLocation(const String & metadata_location)
{
    static constexpr std::string_view metadata_directory = "/metadata/";
    const auto pos = metadata_location.rfind(metadata_directory);
    if (pos == String::npos || metadata_location.find('/', pos + metadata_directory.size()) != String::npos)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Metadata location '{}' is not of the form '<table location>/metadata/<file>'", metadata_location);
    return metadata_location.substr(0, pos);
}

String nextMetadataLocation(const String & current_metadata_location, const String & compression_suffix)
{
#if USE_AVRO
    /// A registered file can have any name. A name without version counts as -1, as in Iceberg Java.
    const auto file_name = current_metadata_location.substr(current_metadata_location.rfind('/') + 1);
    const auto version = tryGetMetadataFileVersion(file_name).value_or(-1);
    return fmt::format(
        "{}/metadata/v{}-{}{}.metadata.json",
        tableLocationFromMetadataLocation(current_metadata_location),
        version + 1,
        toString(UUIDHelpers::generateV4()),
        compression_suffix);
#else
    UNUSED(compression_suffix);
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot compute the next metadata location for '{}': ClickHouse was built without Avro support", current_metadata_location);
#endif
}

}

}
