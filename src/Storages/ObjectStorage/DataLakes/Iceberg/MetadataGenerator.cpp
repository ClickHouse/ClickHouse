#include <IO/ReadHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>

#include <algorithm>
#include <climits>
#include <limits>
#include <optional>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/JSON/Parser.h>

#include <Common/randomSeed.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>

#if USE_AVRO

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}


namespace DB
{

namespace
{

/// Only the incremental refreshable-MV append supplies a new cursor; every other snapshot must carry the parent's forward, else the next refresh re-appends already-materialized rows.
void carryForwardRefreshCursor(
    Poco::JSON::Object::Ptr summary, Poco::JSON::Object::Ptr parent_snapshot, const std::optional<String> & new_cursor)
{
    std::optional<String> cursor = new_cursor;
    if (!cursor.has_value() && parent_snapshot && parent_snapshot->has(Iceberg::f_summary))
    {
        auto parent_summary = parent_snapshot->get(Iceberg::f_summary).extract<Poco::JSON::Object::Ptr>();
        if (parent_summary->has(Iceberg::f_refresh_cursor))
            cursor = parent_summary->getValue<String>(Iceberg::f_refresh_cursor);
    }
    if (cursor.has_value())
        summary->set(Iceberg::f_refresh_cursor, *cursor);
}

/// Read a numeric `total-*` field from the parent snapshot's summary, returning std::nullopt when absent or null.
std::optional<Int64> readParentTotal(Poco::JSON::Object::Ptr parent_snapshot, const char * field_name)
{
    if (!parent_snapshot || !parent_snapshot->has(Iceberg::f_summary))
        return std::nullopt;
    auto parent_summary = parent_snapshot->getObject(Iceberg::f_summary);
    if (!parent_summary || !parent_summary->has(field_name) || parent_summary->isNull(field_name))
        return std::nullopt;
    return parse<Int64>(parent_summary->getValue<String>(field_name));
}

/// Write the standard `total-*` counters into `summary` by adding each per-field delta to the corresponding parent value.
void setSnapshotTotals(
    Poco::JSON::Object::Ptr summary,
    Poco::JSON::Object::Ptr parent_snapshot,
    Int64 added_records,
    Int64 added_files_size,
    Int64 added_data_files,
    Int64 added_delete_files,
    Int64 added_position_deletes,
    Int64 added_equality_deletes)
{
    /// Data totals (records, files size, data files) describe the whole table state.
    auto set_data_total = [&](const char * field_name, Int64 added)
    {
        /// No parent snapshot: this is the base snapshot, so its total is exactly what it adds.
        if (!parent_snapshot)
        {
            summary->set(field_name, std::to_string(added));
            return;
        }
        auto parent_value = readParentTotal(parent_snapshot, field_name);
        if (!parent_value.has_value())
        {
            /// A zero delta leaves the total exactly as the parent had it, so an absent counter is carried
            /// forward by staying absent; a non-zero delta genuinely cannot be derived from a missing total.
            if (added == 0)
                return;
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot derive Iceberg snapshot total '{}': the parent snapshot's summary omits it",
                field_name);
        }
        summary->set(field_name, std::to_string(*parent_value + added));
    };
    /// Delete-family totals: a counter the parent omits is unknown, not "no deletes", so it stays absent.
    auto set_delete_total = [&](const char * field_name, Int64 added)
    {
        std::optional<Int64> parent_value = 0;
        if (parent_snapshot)
            parent_value = readParentTotal(parent_snapshot, field_name);
        if (!parent_value.has_value())
            return;
        summary->set(field_name, std::to_string(std::max<Int64>(0, *parent_value + added)));
    };
    set_data_total(Iceberg::f_total_records, added_records);
    set_data_total(Iceberg::f_total_files_size, added_files_size);
    set_data_total(Iceberg::f_total_data_files, added_data_files);
    set_delete_total(Iceberg::f_total_delete_files, added_delete_files);
    set_delete_total(Iceberg::f_total_position_deletes, added_position_deletes);
    set_delete_total(Iceberg::f_total_equality_deletes, added_equality_deletes);
}

constexpr UInt32 max_iceberg_decimal_precision = 38;

bool checkValidSchemaEvolution(const Poco::Dynamic::Var & old_type, const Poco::Dynamic::Var & new_type)
{
    /// A primitive type is a string, such as "long" or "decimal(9, 2)". A nested type is an object; changing it is not supported.
    if (!old_type.isString() || !new_type.isString())
        return false;
    return Iceberg::IcebergSchemaProcessor::allowPrimitiveTypeConversion(old_type.extract<String>(), new_type.extract<String>());
}

void assignIdAndAppendSchema(Poco::JSON::Object::Ptr & metadata, Poco::JSON::Array::Ptr & schemas, Poco::JSON::Object::Ptr & schema)
{
    /// Another writer can make an older schema current without removing newer schemas.
    Int32 max_schema_id = 0;
    for (UInt32 i = 0; i < schemas->size(); ++i)
        max_schema_id = std::max(max_schema_id, schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id));

    if (max_schema_id == std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No more Iceberg schema IDs are available");

    const auto new_schema_id = max_schema_id + 1;
    schema->set(Iceberg::f_schema_id, new_schema_id);
    schemas->add(schema);
    metadata->set(Iceberg::f_current_schema_id, new_schema_id);
}

}

/// Drops the oldest `metadata-log` entries so that at most `max_entries` remain. `logs_written_file` tells whether the
/// log holds the entry of the metadata file being written, besides the previous ones.
static void trimMetadataLog(Poco::JSON::Object::Ptr metadata_object, std::optional<UInt64> max_entries, bool logs_written_file)
{
    if (!metadata_object->has(Iceberg::f_metadata_log))
        return;
    auto metadata_log = metadata_object->getArray(Iceberg::f_metadata_log);

    /// Like the Java implementation, the table property counts the previous versions and keeps at least one.
    /// If the log also holds the entry of the metadata file being written, the property allows one entry more.
    if (metadata_object->has(Iceberg::f_properties))
    {
        auto properties = metadata_object->getObject(Iceberg::f_properties);
        if (properties && properties->has(Iceberg::f_metadata_previous_versions_max))
            max_entries = static_cast<UInt64>(std::max<Int64>(1, parse<Int64>(properties->getValue<String>(Iceberg::f_metadata_previous_versions_max))))
                + (logs_written_file ? 1 : 0);
    }

    if (!max_entries || metadata_log->size() <= *max_entries)
        return;

    const size_t excess = metadata_log->size() - *max_entries;
    if (excess == 1)
    {
        metadata_log->remove(0);
        return;
    }

    Poco::JSON::Array::Ptr trimmed_metadata_log = new Poco::JSON::Array;
    for (auto it = metadata_log->begin() + excess; it != metadata_log->end(); ++it)
        trimmed_metadata_log->add(*it);
    metadata_object->set(Iceberg::f_metadata_log, trimmed_metadata_log);
}

static void addMetadataLogEntry(Poco::JSON::Object::Ptr metadata_object, const String & metadata_file, Int64 timestamp)
{
    if (!metadata_object->has(Iceberg::f_metadata_log))
        metadata_object->set(Iceberg::f_metadata_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));

    Poco::JSON::Object::Ptr new_metadata_item = new Poco::JSON::Object;
    new_metadata_item->set(Iceberg::f_metadata_file, metadata_file);
    new_metadata_item->set(Iceberg::f_timestamp_ms, timestamp);
    metadata_object->getArray(Iceberg::f_metadata_log)->add(new_metadata_item);
}

void appendToMetadataLog(Poco::JSON::Object::Ptr metadata_object, const String & metadata_file, Int64 timestamp, std::optional<UInt64> max_entries)
{
    addMetadataLogEntry(metadata_object, metadata_file, timestamp);
    trimMetadataLog(metadata_object, max_entries, /* logs_written_file */ true);
}

/// `last-column-id` written by some writers does not count nested field ids, so the ids of all schemas are taken into account too.
Int32 getLastAssignedFieldId(const Poco::JSON::Object::Ptr & metadata_object)
{
    Int64 result = metadata_object->getValue<Int32>(Iceberg::f_last_column_id);
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (UInt32 i = 0; i < schemas->size(); ++i)
        result = std::max(result, Iceberg::IcebergSchemaProcessor::getMaxFieldId(schemas->getObject(i)->getArray(Iceberg::f_fields)));
    return static_cast<Int32>(result);
}

MetadataGenerator::MetadataGenerator(Poco::JSON::Object::Ptr metadata_object_, std::optional<UInt64> metadata_previous_versions_max_)
    : metadata_object(metadata_object_)
    , metadata_previous_versions_max(metadata_previous_versions_max_)
    , gen(randomSeed())
    , dis(1, std::numeric_limits<Int64>::max())
{
}

Int64 MetadataGenerator::getMaxSequenceNumber()
{
    /// Use the authoritative top-level field per Iceberg V2 spec, since iterating snapshots is unreliable when history is pruned.
    if (metadata_object->has(Iceberg::f_last_sequence_number))
        return metadata_object->getValue<Int64>(Iceberg::f_last_sequence_number);

    auto snapshots = metadata_object->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
    Int64 max_seq_number = 0;

    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        auto seq_number = snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
        max_seq_number = std::max(max_seq_number, seq_number);
    }
    return max_seq_number;
}

Poco::JSON::Object::Ptr MetadataGenerator::getParentSnapshot(Int64 parent_snapshot_id)
{
    auto snapshots = metadata_object->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        auto snapshot_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        if (snapshot_id == parent_snapshot_id)
            return snapshot;
    }
    return nullptr;
}

Int64 MetadataGenerator::generateSnapshotId()
{
    return static_cast<Int64>(dis(gen));
}

MetadataGenerator::NextMetadataResult MetadataGenerator::generateNextMetadata(
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathFromMetadata & previous_metadata_file_path,
    Int64 parent_snapshot_id,
    Int64 added_files,
    Int64 added_records,
    Int64 added_files_size,
    Int64 num_partitions,
    Int64 added_delete_files,
    Int64 num_deleted_rows,
    std::optional<Int64> user_defined_snapshot_id,
    std::optional<Int64> user_defined_timestamp,
    SnapshotOperation operation,
    const std::optional<String> & refresh_cursor,
    const SnapshotRemovals & removals)
{
    int format_version = metadata_object->getValue<Int32>(Iceberg::f_format_version);

    /// These arrays are optional per the Iceberg spec, so external metadata may omit them.
    /// Seed an empty one (as Array::Ptr so getArray/extract see the right type tag) before use.
    for (const auto * field : {Iceberg::f_metadata_log, Iceberg::f_snapshot_log})
        if (!metadata_object->has(field))
            metadata_object->set(field, Poco::JSON::Array::Ptr(new Poco::JSON::Array));

    /// `snapshots` may only be seeded when the table has no current snapshot: with a live
    /// parent snapshot the commit relies on finding its manifest list in `snapshots`, and an
    /// empty list would silently unlink all previously committed data instead of failing.
    if (!metadata_object->has(Iceberg::f_snapshots))
    {
        if (parent_snapshot_id >= 0)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Metadata has a current snapshot with id {} but no `snapshots` list",
                parent_snapshot_id);
        metadata_object->set(Iceberg::f_snapshots, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    }

    Poco::JSON::Object::Ptr new_snapshot = new Poco::JSON::Object;
    if (format_version > 1)
    {
        auto sequence_number = getMaxSequenceNumber() + 1;
        new_snapshot->set(Iceberg::f_metadata_sequence_number, sequence_number);
        metadata_object->set(Iceberg::f_last_sequence_number, sequence_number);
    }
    Int64 snapshot_id = user_defined_snapshot_id.value_or(generateSnapshotId());

    auto manifest_list_path = generator.generateManifestListName(snapshot_id, format_version);
    new_snapshot->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
    if (parent_snapshot_id != -1)
        new_snapshot->set(Iceberg::f_parent_snapshot_id, parent_snapshot_id);

    auto now = std::chrono::system_clock::now();
    auto ms = duration_cast<std::chrono::milliseconds>(now.time_since_epoch());
    Int64 timestamp = user_defined_timestamp.value_or(ms.count());
    new_snapshot->set(Iceberg::f_timestamp_ms, timestamp);
    /// The `metadata-log` entry of the previous file records when that file was written.
    const Int64 previous_last_updated_ms = metadata_object->getValue<Int64>(Iceberg::f_last_updated_ms);
    metadata_object->set(Iceberg::f_last_updated_ms, timestamp);

    auto parent_snapshot = getParentSnapshot(parent_snapshot_id);
    Poco::JSON::Object::Ptr summary = new Poco::JSON::Object;
    /// A merge-on-read DELETE writes position-delete files (num_deleted_rows != 0): per the Iceberg
    /// spec that snapshot is an `overwrite`, not an `append`. Compaction passes `Replace` explicitly,
    /// and TRUNCATE passes `Delete`.
    const char * operation_name = Iceberg::f_append;
    if (operation == SnapshotOperation::Replace)
        operation_name = Iceberg::f_replace;
    else if (operation == SnapshotOperation::Delete)
        operation_name = Iceberg::f_delete;
    else if (num_deleted_rows != 0)
        operation_name = Iceberg::f_overwrite;
    summary->set(Iceberg::f_operation, operation_name);
    carryForwardRefreshCursor(summary, parent_snapshot, refresh_cursor);
    summary->set(Iceberg::f_added_data_files, std::to_string(added_files));
    summary->set(Iceberg::f_added_records, std::to_string(added_records));
    summary->set(Iceberg::f_added_files_size, std::to_string(added_files_size));
    summary->set(Iceberg::f_changed_partition_count, std::to_string(num_partitions));
    if (num_deleted_rows != 0)
    {
        summary->set(Iceberg::f_added_delete_files, std::to_string(added_delete_files));
        summary->set(Iceberg::f_added_position_delete_files, std::to_string(added_delete_files));
        summary->set(Iceberg::f_added_position_deletes, std::to_string(num_deleted_rows));
    }

    if (removals.data_files != 0)
    {
        summary->set(Iceberg::f_deleted_data_files, std::to_string(removals.data_files));
        summary->set(Iceberg::f_deleted_records, std::to_string(removals.records));
    }
    if (removals.files_size != 0)
        summary->set(Iceberg::f_removed_files_size, std::to_string(removals.files_size));
    if (removals.position_delete_files != 0)
    {
        summary->set(Iceberg::f_removed_delete_files, std::to_string(removals.position_delete_files));
        summary->set(Iceberg::f_removed_position_delete_files, std::to_string(removals.position_delete_files));
        summary->set(Iceberg::f_removed_position_deletes, std::to_string(removals.position_deletes));
    }

    if (operation == SnapshotOperation::Delete)
    {
        /// TRUNCATE drops every row the parent held, so report what was removed and reset all
        /// table-wide totals to 0. `readParentTotal` already yields nullopt when there is no parent
        /// or the parent omits the counter, and 0 is the correct answer in both cases.
        const auto deleted_records = readParentTotal(parent_snapshot, Iceberg::f_total_records).value_or(0);
        const auto deleted_data_files = readParentTotal(parent_snapshot, Iceberg::f_total_data_files).value_or(0);
        summary->set(Iceberg::f_deleted_records, std::to_string(deleted_records));
        summary->set(Iceberg::f_deleted_data_files, std::to_string(deleted_data_files));
        for (const auto * field : {
                 Iceberg::f_total_records,
                 Iceberg::f_total_files_size,
                 Iceberg::f_total_data_files,
                 Iceberg::f_total_delete_files,
                 Iceberg::f_total_position_deletes,
                 Iceberg::f_total_equality_deletes})
            summary->set(field, std::to_string(0));
    }
    else
    {
        setSnapshotTotals(
            summary,
            parent_snapshot,
            /*added_records=*/added_records - removals.records,
            /*added_files_size=*/added_files_size - removals.files_size,
            /*added_data_files=*/added_files - removals.data_files,
            /*added_delete_files=*/added_delete_files - removals.position_delete_files,
            /*added_position_deletes=*/num_deleted_rows - removals.position_deletes,
            /*added_equality_deletes=*/0);
    }
    new_snapshot->set(Iceberg::f_summary, summary);

    new_snapshot->set(Iceberg::f_schema_id, metadata_object->getValue<Int32>(Iceberg::f_current_schema_id));
    new_snapshot->set(Iceberg::f_manifest_list, manifest_list_path.serialize());

    if (format_version >= 3)
    {
        Int64 next_row_id = metadata_object->has(Iceberg::f_next_row_id) && !metadata_object->isNull(Iceberg::f_next_row_id)
            ? metadata_object->getValue<Int64>(Iceberg::f_next_row_id)
            : 0;
        /// `added-rows` and the table's `next-row-id` are set by `Snapshot::writeManifestList`, which assigns the row ids.
        new_snapshot->set(Iceberg::f_first_row_id, next_row_id);
    }

    metadata_object->getArray(Iceberg::f_snapshots)->add(new_snapshot);
    metadata_object->set(Iceberg::f_current_snapshot_id, snapshot_id);

    if (!metadata_object->has(Iceberg::f_refs))
        metadata_object->set(Iceberg::f_refs, Poco::JSON::Object::Ptr(new Poco::JSON::Object));

    if (!metadata_object->getObject(Iceberg::f_refs)->has(Iceberg::f_main))
    {
        Poco::JSON::Object::Ptr branch = new Poco::JSON::Object;
        branch->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
        branch->set(Iceberg::f_type, Iceberg::f_branch);

        metadata_object->getObject(Iceberg::f_refs)->set(Iceberg::f_main, branch);
    }
    else
        metadata_object->getObject(Iceberg::f_refs)->getObject(Iceberg::f_main)->set(Iceberg::f_metadata_snapshot_id, snapshot_id);

    if (!previous_metadata_file_path.empty())
    {
        /// Some writers, including the commits here that add no snapshot, log the metadata file they write,
        /// so the previous file may already be the last entry.
        const String & previous_metadata_file = previous_metadata_file_path.serialize();
        bool already_logged = false;
        if (metadata_object->has(Iceberg::f_metadata_log))
        {
            const auto metadata_log = metadata_object->getArray(Iceberg::f_metadata_log);
            if (metadata_log && metadata_log->size() > 0)
                already_logged = metadata_log->getObject(static_cast<UInt32>(metadata_log->size() - 1))->getValue<String>(Iceberg::f_metadata_file)
                    == previous_metadata_file;
        }
        if (!already_logged)
            addMetadataLogEntry(metadata_object, previous_metadata_file, previous_last_updated_ms);
    }
    /// The log holds only the previous metadata files. It is trimmed even if nothing was added: the limit may
    /// have been lowered since the commit that logged the previous file.
    trimMetadataLog(metadata_object, metadata_previous_versions_max, /* logs_written_file */ false);
    {
        Poco::JSON::Object::Ptr new_snapshot_item = new Poco::JSON::Object;
        new_snapshot_item->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
        new_snapshot_item->set(Iceberg::f_timestamp_ms, timestamp);
        metadata_object->getArray(Iceberg::f_snapshot_log)->add(new_snapshot_item);
    }

    if (added_delete_files > 0)
    {
        if (!metadata_object->has(Iceberg::f_properties))
        {
            Poco::JSON::Object::Ptr properties = new Poco::JSON::Object;
            metadata_object->set(Iceberg::f_properties, properties);
        }
        auto properties = metadata_object->getObject(Iceberg::f_properties);
        properties->set("owner", "root");
        properties->set("write.delete.mode", "merge-on-read");
        properties->set("write.merge.mode", "merge-on-read");
        properties->set("write.update.mode", "merge-on-read");
    }
    Iceberg::setFormatVersion1SchemaAndPartitionSpec(metadata_object);
    return {new_snapshot, manifest_list_path};
}

MetadataGenerator::NextMetadataResult MetadataGenerator::generateManifestOnlySnapshot(
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathFromMetadata & metadata_file_path,
    Int64 parent_snapshot_id)
{
    int format_version = metadata_object->getValue<Int32>(Iceberg::f_format_version);

    /// These arrays are optional per the Iceberg spec, so external metadata may omit them.
    /// Seed an empty one (as Array::Ptr so getArray/extract see the right type tag) before use,
    /// mirroring `generateNextMetadata`; otherwise appending to a missing log dereferences a null array.
    for (const auto * field : {Iceberg::f_metadata_log, Iceberg::f_snapshot_log})
        if (!metadata_object->has(field))
            metadata_object->set(field, Poco::JSON::Array::Ptr(new Poco::JSON::Array));

    /// A manifest-only rewrite always runs against a table with a current snapshot, so `snapshots`
    /// must already be present. Guard the same way as `generateNextMetadata` instead of dereferencing
    /// a null array below: with a live parent snapshot a missing `snapshots` list is corrupt metadata.
    if (!metadata_object->has(Iceberg::f_snapshots))
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Metadata has a current snapshot with id {} but no `snapshots` list",
            parent_snapshot_id);

    Poco::JSON::Object::Ptr new_snapshot = new Poco::JSON::Object;
    if (format_version > 1)
    {
        auto sequence_number = getMaxSequenceNumber() + 1;
        new_snapshot->set(Iceberg::f_metadata_sequence_number, sequence_number);
        metadata_object->set(Iceberg::f_last_sequence_number, sequence_number);
    }
    Int64 snapshot_id = generateSnapshotId();

    auto manifest_list_path = generator.generateManifestListName(snapshot_id, format_version);
    new_snapshot->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
    new_snapshot->set(Iceberg::f_parent_snapshot_id, parent_snapshot_id);

    auto now = std::chrono::system_clock::now();
    auto ms = duration_cast<std::chrono::milliseconds>(now.time_since_epoch());
    Int64 timestamp = ms.count();
    new_snapshot->set(Iceberg::f_timestamp_ms, timestamp);
    metadata_object->set(Iceberg::f_last_updated_ms, timestamp);

    auto parent_snapshot = getParentSnapshot(parent_snapshot_id);

    /// Manifest-only rewrite: all added-* deltas are zero so `total-*` counters are inherited unchanged from the parent.
    Poco::JSON::Object::Ptr summary = new Poco::JSON::Object;
    summary->set(Iceberg::f_operation, Iceberg::f_replace);
    carryForwardRefreshCursor(summary, parent_snapshot, std::nullopt);
    summary->set(Iceberg::f_added_data_files, "0");
    summary->set(Iceberg::f_added_records, "0");
    summary->set(Iceberg::f_added_files_size, "0");
    summary->set(Iceberg::f_changed_partition_count, "0");

    setSnapshotTotals(
        summary,
        parent_snapshot,
        /*added_records=*/0,
        /*added_files_size=*/0,
        /*added_data_files=*/0,
        /*added_delete_files=*/0,
        /*added_position_deletes=*/0,
        /*added_equality_deletes=*/0);
    new_snapshot->set(Iceberg::f_summary, summary);

    new_snapshot->set(Iceberg::f_schema_id, metadata_object->getValue<Int32>(Iceberg::f_current_schema_id));
    new_snapshot->set(Iceberg::f_manifest_list, manifest_list_path.serialize());

    metadata_object->getArray(Iceberg::f_snapshots)->add(new_snapshot);
    metadata_object->set(Iceberg::f_current_snapshot_id, snapshot_id);

    /// `refs` is optional per the Iceberg spec. Seed it as Object::Ptr, not as a raw pointer:
    /// `getObject` below matches on typeid(Object::Ptr) and returns null for any other type tag.
    if (!metadata_object->has(Iceberg::f_refs))
        metadata_object->set(Iceberg::f_refs, Poco::JSON::Object::Ptr(new Poco::JSON::Object));

    if (!metadata_object->getObject(Iceberg::f_refs)->has(Iceberg::f_main))
    {
        Poco::JSON::Object::Ptr branch = new Poco::JSON::Object;
        branch->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
        branch->set(Iceberg::f_type, Iceberg::f_branch);
        metadata_object->getObject(Iceberg::f_refs)->set(Iceberg::f_main, branch);
    }
    else
    {
        metadata_object->getObject(Iceberg::f_refs)->getObject(Iceberg::f_main)->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
    }

    appendToMetadataLog(metadata_object, metadata_file_path.serialize(), timestamp, metadata_previous_versions_max);
    {
        Poco::JSON::Object::Ptr new_snapshot_item = new Poco::JSON::Object;
        new_snapshot_item->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
        new_snapshot_item->set(Iceberg::f_timestamp_ms, timestamp);
        metadata_object->getArray(Iceberg::f_snapshot_log)->add(new_snapshot_item);
    }

    return {new_snapshot, manifest_list_path};
}

void MetadataGenerator::generateDropColumnMetadata(const String & column_name)
{
    auto current_schema_id = metadata_object->getValue<Int32>(Iceberg::f_current_schema_id);

    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (UInt32 i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(i);
            break;
        }
    }

    if (!current_schema)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found schema with id {}", current_schema_id);
    current_schema = Iceberg::deepCopy(current_schema);

    auto fields = current_schema->getArray(Iceberg::f_fields);
    UInt32 index_to_drop = static_cast<UInt32>(fields->size());
    for (UInt32 i = 0; i < fields->size(); ++i)
    {
        if (fields->getObject(i)->getValue<String>(Iceberg::f_name) == column_name)
        {
            index_to_drop = i;
            break;
        }
    }
    if (index_to_drop == fields->size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found column {}", column_name);
    current_schema->getArray(Iceberg::f_fields)->remove(index_to_drop);
    assignIdAndAppendSchema(metadata_object, schemas, current_schema);
}

void MetadataGenerator::generateAddColumnMetadata(const String & column_name, DataTypePtr type)
{
    if (!type->isNullable() && !Iceberg::isIcebergVariantType(type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg spec doesn't allow to add non-nullable columns");
    auto current_schema_id = metadata_object->getValue<Int32>(Iceberg::f_current_schema_id);

    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (UInt32 i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(i);
            break;
        }
    }

    if (!current_schema)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found schema with id {}", current_schema_id);
    current_schema = Iceberg::deepCopy(current_schema);

    auto existing_fields = current_schema->getArray(Iceberg::f_fields);
    for (UInt32 i = 0; i < existing_fields->size(); ++i)
    {
        if (existing_fields->getObject(i)->getValue<String>(Iceberg::f_name) == column_name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column {} already exists", column_name);
    }

    /// The new top-level field takes the next id; nested tuple/array/map
    /// children (when `type` is complex) take the ids after it via the shared
    /// `iter`. After getIcebergType `iter` is the max assigned id, which is what
    /// last-column-id must record so every added child gets a globally unique id.
    Int32 new_field_id = getLastAssignedFieldId(metadata_object) + 1;
    Int32 iter = new_field_id;
    auto new_type = Iceberg::getIcebergType(type, iter);
    Iceberg::checkIcebergTypeSupportedByFormatVersion(new_type.first, metadata_object->getValue<Int32>(Iceberg::f_format_version), column_name);
    metadata_object->set(Iceberg::f_last_column_id, iter);

    Poco::JSON::Object::Ptr new_field = new Poco::JSON::Object;
    new_field->set(Iceberg::f_id, new_field_id);
    new_field->set(Iceberg::f_name, column_name);
    new_field->set(Iceberg::f_required, new_type.second);
    new_field->set(Iceberg::f_type, new_type.first);

    current_schema->getArray(Iceberg::f_fields)->add(new_field);
    assignIdAndAppendSchema(metadata_object, schemas, current_schema);
}

void MetadataGenerator::generateModifyColumnMetadata(const String & column_name, DataTypePtr type)
{
    auto current_schema_id = metadata_object->getValue<Int32>(Iceberg::f_current_schema_id);

    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (UInt32 i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(i);
            break;
        }
    }

    if (!current_schema)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found schema with id {}", current_schema_id);
    current_schema = Iceberg::deepCopy(current_schema);
    auto last_column_id = metadata_object->getValue<Int32>(Iceberg::f_last_column_id);

    auto new_type = Iceberg::getIcebergType(type, last_column_id);
    Iceberg::checkIcebergTypeSupportedByFormatVersion(new_type.first, metadata_object->getValue<Int32>(Iceberg::f_format_version), column_name);
    auto schema_fields = current_schema->getArray(Iceberg::f_fields);

    bool found = false;
    for (UInt32 i = 0; i < schema_fields->size(); ++i)
    {
        auto current_field = schema_fields->getObject(i);
        if (current_field->getValue<String>(Iceberg::f_name) == column_name)
        {
            const auto old_field_type = current_field->get(Iceberg::f_type);
            if (!checkValidSchemaEvolution(old_field_type, new_type.first))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg spec doesn't allow schema evolution to type {}", type->getPrettyName());

            /// The Iceberg spec limits the precision of a decimal to 38. A table with a wider decimal
            /// cannot be loaded by the readers that enforce it, so do not promote a column to such a type.
            const auto nested_type = removeNullable(type);
            if (isDecimal(nested_type) && getDecimalPrecision(*nested_type) > max_iceberg_decimal_precision
                && old_field_type.convert<String>() != new_type.first.convert<String>())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Iceberg spec doesn't allow schema evolution to type {}: the maximum precision of an Iceberg decimal is {}",
                    type->getPrettyName(),
                    max_iceberg_decimal_precision);

            auto old_type = Iceberg::deepCopy(current_field);
            current_field->set(Iceberg::f_type, new_type.first);
            if (!current_field->getValue<bool>(Iceberg::f_required) && new_type.second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg spec doesn't allow change type from nullable to non-nullable {}", type->getPrettyName());

            current_field->set(Iceberg::f_required, new_type.second);
            found = true;
            break;
        }
    }

    if (!found)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found column {}", column_name);

    assignIdAndAppendSchema(metadata_object, schemas, current_schema);
}

void MetadataGenerator::generateRenameColumnMetadata(const String & column_name, const String & new_column_name)
{
    auto current_schema_id = metadata_object->getValue<Int32>(Iceberg::f_current_schema_id);

    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (UInt32 i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(i);
            break;
        }
    }

    if (!current_schema)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found schema with id {}", current_schema_id);
    current_schema = Iceberg::deepCopy(current_schema);

    auto schema_fields = current_schema->getArray(Iceberg::f_fields);

    for (UInt32 i = 0; i < schema_fields->size(); ++i)
    {
        if (schema_fields->getObject(i)->getValue<String>(Iceberg::f_name) == new_column_name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column {} already exists", new_column_name);
    }

    bool found = false;
    for (UInt32 i = 0; i < schema_fields->size(); ++i)
    {
        auto current_field = schema_fields->getObject(i);
        if (current_field->getValue<String>(Iceberg::f_name) == column_name)
        {
            current_field->set(Iceberg::f_name, new_column_name);
            found = true;
            break;
        }
    }

    if (!found)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not found column {}", column_name);

    assignIdAndAppendSchema(metadata_object, schemas, current_schema);
}

}

#endif
