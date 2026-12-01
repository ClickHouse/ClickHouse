#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>

#include <algorithm>

#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/AvroSchema.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <base/arithmeticOverflow.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Compiler.hh>
#include <DataFile.hh>
#include <Generic.hh>
#include <ValidSchema.hh>

#include <Poco/JSON/Array.h>
#include <Poco/String.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
// Clang analyzer wrongly thinks the avro GenericDatum value can be uninitialized.

namespace
{

/// Whether every field can get real bounds. A field summary with `contains_null = false` and no bounds
/// claims the field holds no value, so a spec-compliant reader skips the whole manifest.
bool canWritePartitionSummary(const std::vector<ManifestPartitionSummary::FieldSummary> & fields)
{
    for (const auto & field_summary : fields)
        if (field_summary.bounds_unavailable)
            return false;
    return true;
}

/// Positions of the `bucket[N]` fields of partition spec `spec_id`, whose Iceberg type is `int`.
VectorWithMemoryTracking<bool> bucketPartitionFields(const Poco::JSON::Object & metadata, Int32 spec_id)
{
    VectorWithMemoryTracking<bool> result;
    const auto specs = metadata.getArray(Iceberg::f_partition_specs);
    for (UInt32 i = 0; specs && i < specs->size(); ++i)
    {
        const auto spec = specs->getObject(i);
        if (!spec || spec->optValue<Int32>(Iceberg::f_spec_id, -1) != spec_id)
            continue;
        const auto fields = spec->getArray(Iceberg::f_fields);
        for (UInt32 j = 0; fields && j < fields->size(); ++j)
        {
            const auto field = fields->getObject(j);
            result.push_back(field && Poco::toLower(field->optValue<String>(Iceberg::f_transform, "")).starts_with("bucket["));
        }
        break;
    }
    return result;
}

/// Narrows a `bucket[N]` bound written as an 8-byte `long` to the 4 bytes of an Iceberg `int`. False if the
/// bound is a bucket number in neither width.
template <typename Bytes>
bool narrowBucketBound(Bytes & bound)
{
    if (bound.size() == 8 && static_cast<UInt8>(bound[3]) < 0x80
        && std::all_of(bound.begin() + 4, bound.end(), [](auto byte) { return byte == 0; }))
        bound.resize(4);
    return bound.size() == 4;
}

/// The same check for summaries copied from an existing manifest-list entry, which also narrows their `bucket[N]` bounds.
bool sanitizeCarriedForwardPartitionSummaries(PartitionFieldSummaries & fields, const VectorWithMemoryTracking<bool> & bucket_fields)
{
    for (size_t i = 0; i < fields.size(); ++i)
    {
        auto & field_summary = fields[i];
        if (i < bucket_fields.size() && bucket_fields[i])
            for (auto * bound : {&field_summary.lower_bound, &field_summary.upper_bound})
                if (*bound && !narrowBucketBound(**bound))
                    return false;
        if (!field_summary.contains_null && !field_summary.contains_nan && !(field_summary.lower_bound && field_summary.upper_bound))
            return false;
    }
    return true;
}

/// Whether a parent entry's `partitions` holds no such empty-range summary and can be copied, narrowing its
/// `bucket[N]` bounds. Fails closed: `partitions` is optional, and its absence only makes the manifest unskippable.
bool sanitizeCarriedForwardPartitionSummaries(avro::GenericDatum & partitions, const VectorWithMemoryTracking<bool> & bucket_fields)
{
    if (partitions.type() == avro::AVRO_NULL)
        return true;
    if (partitions.type() != avro::AVRO_ARRAY)
        return false;

    auto & summaries = partitions.value<avro::GenericArray>().value();
    for (size_t i = 0; i < summaries.size(); ++i)
    {
        if (summaries[i].type() != avro::AVRO_RECORD)
            return false;
        auto & summary = summaries[i].value<avro::GenericRecord>();

        if (!summary.hasField(Iceberg::f_contains_null) || !summary.hasField(Iceberg::f_lower_bound)
            || !summary.hasField(Iceberg::f_upper_bound))
            return false;
        if (summary.field(Iceberg::f_contains_null).type() != avro::AVRO_BOOL)
            return false;
        if (i < bucket_fields.size() && bucket_fields[i])
            for (const char * bound_name : {Iceberg::f_lower_bound, Iceberg::f_upper_bound})
            {
                auto & bound = summary.field(bound_name);
                if (bound.type() == avro::AVRO_BYTES && !narrowBucketBound(bound.value<std::vector<uint8_t>>()))
                    return false;
            }
        if (summary.field(Iceberg::f_contains_null).value<bool>())
            continue;
        if (summary.hasField(Iceberg::f_contains_nan) && summary.field(Iceberg::f_contains_nan).type() == avro::AVRO_BOOL
            && summary.field(Iceberg::f_contains_nan).value<bool>())
            continue;
        if (summary.field(Iceberg::f_lower_bound).type() != avro::AVRO_BYTES
            || summary.field(Iceberg::f_upper_bound).type() != avro::AVRO_BYTES)
            return false;
    }
    return true;
}

}

ManifestListEntry::ManifestListEntry(const Manifest & manifest)
    : path(manifest.getPath())
    , size(manifest.getSize())
    , partition_spec_id(manifest.getPartitioning().spec_id)
    , content_type(manifest.getContentType())
    , partition_summary(manifest.getPartitionSummary())
    , added_files_count(manifest.getAddedFilesCount())
    , added_rows_count(manifest.getAddedRowsCount())
    , existing_files_count(manifest.getExistingFilesCount())
    , existing_rows_count(manifest.getExistingRowsCount())
    , min_sequence_number(manifest.getMinExistingSequenceNumber())
{
}

bool ManifestListEntry::keepsLineage() const
{
    return existing_files_count > 0 || added_snapshot_id || sequence_number || min_sequence_number;
}

Snapshot::Snapshot(const Poco::JSON::Object::Ptr & metadata_, const Poco::JSON::Object::Ptr & snapshot_, IcebergPathFromMetadata manifest_list_path_)
    : metadata(metadata_)
    , snapshot(snapshot_)
    , manifest_list_path(std::move(manifest_list_path_))
{
}

void Snapshot::addManifest(const Manifest & manifest)
{
    manifests.emplace_back(manifest);
}

void Snapshot::addManifest(ManifestListEntry entry)
{
    manifests.push_back(std::move(entry));
}

void Snapshot::addDeleteManifest(DeleteManifestListEntry entry)
{
    delete_manifests.push_back(std::move(entry));
}

void Snapshot::carryOverParentManifests(std::optional<std::unordered_set<String>> paths)
{
    carry_over_parent_manifests = true;
    carried_over_parent_manifests = std::move(paths);
}

void Snapshot::writeManifestList(
    WriteBuffer & buf, const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context)
{
    const bool manifest_rewrite = std::ranges::any_of(manifests, [](const auto & manifest) { return manifest.keepsLineage(); });

    Int32 version = metadata->getValue<Int32>(Iceberg::f_format_version);
    String schema_representation;
    if (version == 1)
        schema_representation = manifest_list_v1_schema;
    else if (version == 2)
        schema_representation = manifest_list_v2_schema;
    else if (version == 3)
        schema_representation = manifest_list_v3_schema;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported iceberg format-version {}", version);

    auto schema = avro::compileJsonSchemaFromString(schema_representation); // NOLINT

    auto adapter = std::make_unique<OutputStreamWriteBufferAdapter>(buf);
    avro::DataFileWriter<avro::GenericDatum> writer(std::move(adapter), schema);
    /// See Manifest::write: avro-cpp drops the Iceberg field-id/element-id attributes, so
    /// write the original id-carrying JSON as the avro.schema header for external readers.
    writer.setMetadata(Iceberg::f_avro_schema, schema_representation);
    writer.setMetadata(Iceberg::f_format_version, std::to_string(version));

    /// Writes the `partitions` field summary of one manifest-list entry; readers use its bounds to skip whole
    /// manifests. Left null when no summaries are supplied (unpartitioned table).
    auto write_partition_summary = [&](avro::GenericRecord & entry, const ManifestPartitionSummary & partition_summary)
    {
        if (!canWritePartitionSummary(partition_summary.getFields()))
            return;

        auto & partitions_field = entry.field(Iceberg::f_partitions);
        partitions_field.selectBranch(1);
        auto & summaries = partitions_field.value<avro::GenericArray>();
        auto summary_schema = summaries.schema()->leafAt(0);
        for (const auto & field_summary : partition_summary.getFields())
        {
            avro::GenericDatum summary_datum(summary_schema);
            auto & summary_record = summary_datum.value<avro::GenericRecord>();
            summary_record.field(Iceberg::f_contains_null) = avro::GenericDatum(field_summary.contains_null);
            if (field_summary.contains_nan)
            {
                /// NaN float/double partition values are recorded via `contains_nan`, never as ordered bounds.
                auto & contains_nan = summary_record.field(Iceberg::f_contains_nan);
                contains_nan.selectBranch(1);
                contains_nan.value<bool>() = true;
            }
            if (field_summary.lower_bound && field_summary.upper_bound)
            {
                auto & lower = summary_record.field(Iceberg::f_lower_bound);
                lower.selectBranch(1);
                lower.value<std::vector<uint8_t>>() = dumpFieldToBytes(*field_summary.lower_bound, field_summary.type);
                auto & upper = summary_record.field(Iceberg::f_upper_bound);
                upper.selectBranch(1);
                upper.value<std::vector<uint8_t>>() = dumpFieldToBytes(*field_summary.upper_bound, field_summary.type);
            }
            summaries.value().push_back(summary_datum);
        }
    };

    Int64 snapshot_first_row_id = 0;
    Int64 next_first_row_id = 0;
    if (version > 2)
    {
        if (manifest_rewrite)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Rewriting an Iceberg manifest list is not supported for format-version 3: the row-lineage "
                "'first_row_id' of a rewritten manifest is not round-tripped");
        if (!snapshot->has(Iceberg::f_first_row_id) || snapshot->isNull(Iceberg::f_first_row_id))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Snapshot of a format-version 3 Iceberg table has no '{}', cannot assign row ids to the added data files",
                Iceberg::f_first_row_id);
        snapshot_first_row_id = snapshot->getValue<Int64>(Iceberg::f_first_row_id);
        if (snapshot_first_row_id < 0)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Snapshot of a format-version 3 Iceberg table has a negative '{}' ({}), cannot assign row ids",
                Iceberg::f_first_row_id,
                snapshot_first_row_id);
        next_first_row_id = snapshot_first_row_id;
    }
    auto reserve_row_ids = [&](Int64 rows)
    {
        const Int64 first_row_id = next_first_row_id;
        if (common::addOverflow(first_row_id, rows, next_first_row_id))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Cannot assign row ids to {} rows starting at row id {}: the row id overflows",
                rows,
                first_row_id);
        return first_row_id;
    };
    if (carry_over_parent_manifests && !(carried_over_parent_manifests && carried_over_parent_manifests->empty()))
    {
        auto parent_snapshot_id = snapshot->getValue<Int64>(Iceberg::f_parent_snapshot_id);
        auto snapshots = metadata->getArray(Iceberg::f_snapshots);
        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            if (snapshots->getObject(static_cast<UInt32>(i))->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == parent_snapshot_id)
            {
                auto manifest_list = Iceberg::IcebergPathFromMetadata::deserialize(
                    snapshots->getObject(static_cast<UInt32>(i))->getValue<String>(Iceberg::f_manifest_list));

                auto resolved_manifest_list_path = path_resolver.resolve(manifest_list);
                forEachAvroEntry(resolved_manifest_list_path, object_storage, context, "IcebergWrites",
                    [&](const avro::GenericDatum & datum)
                    {
                        if (datum.type() != avro::AVRO_RECORD)
                            throw Exception(
                                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                "Manifest list {} contains an entry with Avro type {}, but a record is required",
                                resolved_manifest_list_path,
                                static_cast<int>(datum.type()));

                        const avro::GenericRecord & old_entry = datum.value<avro::GenericRecord>();

                        auto validate_field_type = [&](const String & field_name, avro::Type expected_type) -> const avro::GenericDatum &
                        {
                            if (!old_entry.hasField(field_name))
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} entry is missing required field '{}'",
                                    resolved_manifest_list_path,
                                    field_name);

                            const avro::GenericDatum & field = old_entry.field(field_name);
                            if (field.type() != expected_type)
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} field '{}' has Avro type {}, but type {} is required",
                                    resolved_manifest_list_path,
                                    field_name,
                                    static_cast<int>(field.type()),
                                    static_cast<int>(expected_type));

                            return field;
                        };

                        const avro::GenericDatum & old_manifest_path = validate_field_type(Iceberg::f_manifest_path, avro::AVRO_STRING);

                        /// When a path filter is supplied, copy only the matching entries.
                        if (carried_over_parent_manifests
                            && !carried_over_parent_manifests->contains(old_manifest_path.value<std::string>()))
                            return;
                        avro::GenericDatum new_datum(schema.root());
                        avro::GenericRecord & new_entry = new_datum.value<avro::GenericRecord>();

                        auto copy_required_field = [&](const String & field_name, avro::Type expected_type)
                        {
                            new_entry.field(field_name) = validate_field_type(field_name, expected_type);
                        };

                        new_entry.field(f_manifest_path) = old_manifest_path;
                        copy_required_field(Iceberg::f_manifest_length, avro::AVRO_LONG);
                        copy_required_field(Iceberg::f_partition_spec_id, avro::AVRO_INT);
                        /// iceberg-spark changed `f_added_snapshot_id` from 'null, long' to 'long' (apache/iceberg#11626); rewrite with the new schema in case we read the old type.
                        if (old_entry.hasField(Iceberg::f_added_snapshot_id))
                        {
                            const avro::GenericDatum & old_added_snapshot_id_entry = old_entry.field(Iceberg::f_added_snapshot_id);
                            if (old_added_snapshot_id_entry.type() != avro::AVRO_LONG)
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} field '{}' has Avro type {}, but a non-null long is required",
                                    resolved_manifest_list_path,
                                    Iceberg::f_added_snapshot_id,
                                    static_cast<int>(old_added_snapshot_id_entry.type()));

                            new_entry.field(f_added_snapshot_id) = old_added_snapshot_id_entry.value<Int64>();
                        }
                        else
                            /// This only happens when we read data written by a old version of iceberg, which violates the spec of iceberg.
                            throw Exception(
                                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                "Manifest list {} has null value for field '{}', but it is required",
                                resolved_manifest_list_path,
                                Iceberg::f_added_snapshot_id);
                        auto add_field_to_datum = [&](const String & field)
                        {
                            if (old_entry.hasField(field))
                                new_entry.field(field) = old_entry.field(field);
                        };
                        /// v1 lists hold the counts as `["null", T]` unions and avro-cpp encodes a datum by its own union-ness, so each
                        /// count is rebuilt in the new list's shape. Iceberg Java < 1.5 names the file counts `added_data_files_count` etc.
                        auto copy_count = [&](const String & field, const char * old_name, avro::Type type)
                        {
                            String source = field;
                            if (!old_entry.hasField(source) && old_name)
                                source = old_name;
                            if (!old_entry.hasField(source) || old_entry.field(source).type() == avro::AVRO_NULL)
                            {
                                if (version > 1)
                                    throw Exception(
                                        ErrorCodes::NOT_IMPLEMENTED,
                                        "Cannot carry manifest {} of manifest list {} over into a format-version {} manifest list: it has "
                                        "no '{}', and recomputing it from the manifest is not supported",
                                        old_manifest_path.value<std::string>(),
                                        resolved_manifest_list_path,
                                        version,
                                        field);
                                return;
                            }
                            const avro::GenericDatum & value = validate_field_type(source, type);
                            if (type == avro::AVRO_INT)
                                setVersionedField(new_entry, value.value<Int32>(), field);
                            else
                                setVersionedField(new_entry, value.value<Int64>(), field);
                        };
                        copy_count(Iceberg::f_added_files_count, Iceberg::f_added_data_files_count, avro::AVRO_INT);
                        copy_count(Iceberg::f_existing_files_count, Iceberg::f_existing_data_files_count, avro::AVRO_INT);
                        copy_count(Iceberg::f_deleted_files_count, Iceberg::f_deleted_data_files_count, avro::AVRO_INT);
                        copy_count(Iceberg::f_added_rows_count, nullptr, avro::AVRO_LONG);
                        copy_count(Iceberg::f_existing_rows_count, nullptr, avro::AVRO_LONG);
                        copy_count(Iceberg::f_deleted_rows_count, nullptr, avro::AVRO_LONG);
                        if (old_entry.hasField(Iceberg::f_partitions))
                        {
                            avro::GenericDatum partitions = old_entry.field(Iceberg::f_partitions);
                            const Int32 spec_id = new_entry.field(Iceberg::f_partition_spec_id).value<Int32>();
                            if (sanitizeCarriedForwardPartitionSummaries(partitions, bucketPartitionFields(*metadata, spec_id)))
                                new_entry.field(Iceberg::f_partitions) = std::move(partitions);
                        }
                        add_field_to_datum(Iceberg::f_key_metadata);
                        if (version > 1)
                        {
                            add_field_to_datum(Iceberg::f_content);
                            add_field_to_datum(Iceberg::f_sequence_number);
                            add_field_to_datum(Iceberg::f_min_sequence_number);
                        }
                        if (version > 2)
                        {
                            add_field_to_datum(Iceberg::f_manifest_first_row_id);

                            /// A data manifest without `first_row_id` (written before the upgrade to v3) gets one now.
                            const bool has_first_row_id = old_entry.hasField(Iceberg::f_manifest_first_row_id)
                                && old_entry.field(Iceberg::f_manifest_first_row_id).type() != avro::AVRO_NULL;
                            const bool is_data_manifest = !old_entry.hasField(Iceberg::f_content)
                                || validate_field_type(Iceberg::f_content, avro::AVRO_INT).value<Int32>()
                                    == static_cast<Int32>(Iceberg::ManifestFileContentType::DATA);
                            if (!has_first_row_id && is_data_manifest)
                            {
                                const Int64 added_rows = validate_field_type(Iceberg::f_added_rows_count, avro::AVRO_LONG).value<Int64>();
                                const Int64 existing_rows
                                    = validate_field_type(Iceberg::f_existing_rows_count, avro::AVRO_LONG).value<Int64>();
                                Int64 manifest_rows = 0;
                                if (added_rows < 0 || existing_rows < 0 || common::addOverflow(added_rows, existing_rows, manifest_rows))
                                    throw Exception(
                                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                        "Manifest list {} entry has invalid row counts ({} added, {} existing), cannot assign row ids to it",
                                        resolved_manifest_list_path,
                                        added_rows,
                                        existing_rows);
                                setVersionedField(new_entry, reserve_row_ids(manifest_rows), Iceberg::f_manifest_first_row_id);
                            }
                        }
                        writer.write(new_datum);
                    });
                break;
            }
        }
    }

    for (const auto & manifest : manifests)
    {
        avro::GenericDatum entry_datum(schema.root());
        avro::GenericRecord & entry = entry_datum.value<avro::GenericRecord>();

        entry.field(Iceberg::f_manifest_path) = manifest.path.serialize();
        entry.field(Iceberg::f_manifest_length) = manifest.size;
        entry.field(Iceberg::f_partition_spec_id) = manifest.partition_spec_id;
        if (version > 1)
        {
            entry.field(Iceberg::f_content) = static_cast<Int32>(manifest.content_type);
            const Int64 new_sequence_number = snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
            entry.field(Iceberg::f_sequence_number) = manifest.sequence_number.value_or(new_sequence_number);
            entry.field(Iceberg::f_min_sequence_number) = manifest.min_sequence_number.value_or(new_sequence_number);
        }
        entry.field(Iceberg::f_added_snapshot_id)
            = manifest.added_snapshot_id.value_or(snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id));

        setVersionedField(entry, static_cast<Int32>(manifest.added_files_count), Iceberg::f_added_files_count);
        setVersionedField(entry, static_cast<Int32>(manifest.existing_files_count), Iceberg::f_existing_files_count);
        setVersionedField(entry, 0, Iceberg::f_deleted_files_count);
        setVersionedField(entry, manifest.added_rows_count, Iceberg::f_added_rows_count);
        setVersionedField(entry, manifest.existing_rows_count, Iceberg::f_existing_rows_count);
        setVersionedField(entry, 0, Iceberg::f_deleted_rows_count);

        /// Only data files get row ids, so a delete manifest leaves the field null.
        if (version > 2 && manifest.content_type == Iceberg::FileContentType::DATA)
            setVersionedField(entry, reserve_row_ids(manifest.added_rows_count), Iceberg::f_manifest_first_row_id);

        if (manifest.partition_summary)
            write_partition_summary(entry, *manifest.partition_summary);

        writer.write(entry_datum);
    }

    if (!delete_manifests.empty() && version < 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Delete manifests require Iceberg format-version 2 or later, got {}", version);

    for (const auto & delete_manifest : delete_manifests)
    {
        avro::GenericDatum entry_datum(schema.root());
        avro::GenericRecord & entry = entry_datum.value<avro::GenericRecord>();

        const Int64 new_sequence_number = snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
        entry.field(Iceberg::f_manifest_path) = delete_manifest.path.serialize();
        entry.field(Iceberg::f_manifest_length) = delete_manifest.length;
        entry.field(Iceberg::f_partition_spec_id) = delete_manifest.partition_spec_id;
        entry.field(Iceberg::f_content) = static_cast<Int32>(Iceberg::ManifestFileContentType::DELETE);
        entry.field(Iceberg::f_sequence_number) = new_sequence_number;
        entry.field(Iceberg::f_min_sequence_number) = delete_manifest.min_sequence_number.value_or(new_sequence_number);
        entry.field(Iceberg::f_added_snapshot_id) = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        entry.field(Iceberg::f_added_files_count) = delete_manifest.added_files_count;
        entry.field(Iceberg::f_existing_files_count) = delete_manifest.existing_files_count;
        entry.field(Iceberg::f_deleted_files_count) = delete_manifest.deleted_files_count;
        entry.field(Iceberg::f_added_rows_count) = delete_manifest.added_rows_count;
        entry.field(Iceberg::f_existing_rows_count) = delete_manifest.existing_rows_count;
        entry.field(Iceberg::f_deleted_rows_count) = delete_manifest.deleted_rows_count;

        if (delete_manifest.partition_summary)
        {
            write_partition_summary(entry, *delete_manifest.partition_summary);
        }
        else if (auto serialized_partition_summary = delete_manifest.serialized_partition_summary; serialized_partition_summary
                 && sanitizeCarriedForwardPartitionSummaries(
                     *serialized_partition_summary, bucketPartitionFields(*metadata, delete_manifest.partition_spec_id)))
        {
            auto & partitions_field = entry.field(Iceberg::f_partitions);
            partitions_field.selectBranch(1);
            auto & summaries = partitions_field.value<avro::GenericArray>();
            auto summary_schema = summaries.schema()->leafAt(0);
            for (const auto & field_summary : *serialized_partition_summary)
            {
                avro::GenericDatum summary_datum(summary_schema);
                auto & summary_record = summary_datum.value<avro::GenericRecord>();
                summary_record.field(Iceberg::f_contains_null) = avro::GenericDatum(field_summary.contains_null);
                if (field_summary.contains_nan)
                {
                    auto & contains_nan = summary_record.field(Iceberg::f_contains_nan);
                    contains_nan.selectBranch(1);
                    contains_nan.value<bool>() = true;
                }
                if (field_summary.lower_bound && field_summary.upper_bound)
                {
                    auto & lower = summary_record.field(Iceberg::f_lower_bound);
                    lower.selectBranch(1);
                    lower.value<std::vector<uint8_t>>().assign(field_summary.lower_bound->begin(), field_summary.lower_bound->end());
                    auto & upper = summary_record.field(Iceberg::f_upper_bound);
                    upper.selectBranch(1);
                    upper.value<std::vector<uint8_t>>().assign(field_summary.upper_bound->begin(), field_summary.upper_bound->end());
                }
                summaries.value().push_back(summary_datum);
            }
        }

        writer.write(entry_datum);
    }

    /// The snapshot and the table must cover every row id assigned in this manifest list.
    if (version > 2)
    {
        snapshot->set(Iceberg::f_added_rows, next_first_row_id - snapshot_first_row_id);
        metadata->set(Iceberg::f_next_row_id, next_first_row_id);
    }

    writer.close();
}

void Snapshot::writeManifestListToObjectStorage(
    const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context)
{
    auto buffer = object_storage->writeObject(
        StoredObject(path_resolver.resolve(manifest_list_path)),
        WriteMode::Rewrite,
        std::nullopt,
        DBMS_DEFAULT_BUFFER_SIZE,
        context->getWriteSettings());
    writeManifestList(*buffer, object_storage, path_resolver, context);
    buffer->finalize();
}

// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)

}

#endif
