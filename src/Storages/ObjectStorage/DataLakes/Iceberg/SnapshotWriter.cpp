#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>

#include <algorithm>

#include <random>

#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/AvroSchema.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <base/arithmeticOverflow.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>
#include <Common/thread_local_rng.h>

#include <Compiler.hh>
#include <DataFile.hh>
#include <Generic.hh>
#include <ValidSchema.hh>

#include <Poco/JSON/Array.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace DB::Iceberg
{

// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
// Clang analyzer wrongly thinks the avro GenericDatum value can be uninitialized.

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

Snapshot::Snapshot(
    const Poco::JSON::Object::Ptr & metadata_,
    const Poco::JSON::Object::Ptr & snapshot_,
    IcebergPathFromMetadata manifest_list_path_,
    GeneratedMetadataFileWithInfo metadata_file_,
    String base_catalog_metadata_location_)
    : metadata(metadata_)
    , snapshot(snapshot_)
    , manifest_list_path(std::move(manifest_list_path_))
    , metadata_file(std::move(metadata_file_))
    , base_catalog_metadata_location(std::move(base_catalog_metadata_location_))
{
}

Int64 Snapshot::getSnapshotId() const
{
    return snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
}

const GeneratedMetadataFileWithInfo & Snapshot::getMetadataFile() const
{
    if (!metadata_file)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Snapshot {} has no metadata file to commit with", getSnapshotId());
    return *metadata_file;
}

namespace
{

void waitBeforeCommitRetry(const ContextPtr & context, UInt64 delay_ms)
{
    /// The delay is waited in slices, so that `KILL QUERY` and `max_execution_time` interrupt a long one.
    static constexpr UInt64 max_slice_ms = 100;
    auto process_list_element = context->getProcessListElement();
    while (true)
    {
        if (process_list_element)
            process_list_element->checkTimeLimit(OverflowMode::THROW);

        if (delay_ms == 0)
            return;

        const UInt64 slice_ms = std::min(delay_ms, max_slice_ms);
        sleepForMilliseconds(slice_ms);
        delay_ms -= slice_ms;
    }
}

}

Poco::JSON::Object::Ptr Table::readLatestMetadata() const
{
    const auto latest = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        id.getTableName(),
        components.table_path,
        settings,
        components.metadata_cache,
        context,
        log.get(),
        components.table_uuid,
        components.metadata_compression_method,
        /* ignore_metadata_pointer_overrides */ true);
    return getMetadataJSONObject(latest.path, object_storage, nullptr, context, log, latest.compression_method, std::nullopt);
}

bool Snapshot::commit(
    const Table & table, const SnapshotCommitOptions & options, bool & commit_outcome_unknown, const Rebuild & rebuild) const
{
    const auto & path_resolver = table.components.path_resolver;
    const auto version_hint_path = FileNamesGenerator::getVersionHintPath(path_resolver.getTableLocation());
    UInt64 backoff_ms = std::min(options.initial_backoff_ms, options.max_backoff_ms);
    const Snapshot * attempt_snapshot = this;
    std::optional<Snapshot> rebuilt_snapshot;
    for (size_t attempt = 1;; ++attempt)
    {
        if (commitMetadataFile(
                path_resolver,
                attempt_snapshot->getMetadataFile(),
                version_hint_path,
                attempt_snapshot->metadata,
                attempt_snapshot->snapshot,
                attempt_snapshot->base_catalog_metadata_location,
                table.catalog,
                table.id,
                table.settings[DataLakeStorageSetting::iceberg_use_version_hint],
                [&] { return table.readLatestMetadata(); },
                options.fail_points,
                options.operation,
                commit_outcome_unknown,
                table.object_storage,
                table.context,
                table.log))
            return true;

        table.object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(attempt_snapshot->manifest_list_path)));
        if (attempt >= options.max_attempts)
            return false;

        /// The writers that lost the same race would otherwise look up the new base and commit at the same moment again,
        /// and only one of them would win again. The delay is taken before the lookup in `rebuild`, so that the base the
        /// next attempt commits on is as recent as possible.
        if (backoff_ms > 0)
        {
            waitBeforeCommitRetry(table.context, std::uniform_int_distribution<UInt64>(0, backoff_ms)(thread_local_rng));
            backoff_ms = backoff_ms > options.max_backoff_ms / 2 ? options.max_backoff_ms : backoff_ms * 2;
        }

        LOG_DEBUG(table.log, "The {} commit attempt {} was refused by a concurrent commit, retrying", options.operation, attempt);
        rebuilt_snapshot = rebuild(attempt);
        if (!rebuilt_snapshot)
            return false;
        attempt_snapshot = &*rebuilt_snapshot;
    }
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
            /// A type whose bounds we cannot serialize (e.g. `UUID`) leaves the bounds null, matching the data-file statistics path.
            if (!field_summary.bounds_unavailable && field_summary.lower_bound && field_summary.upper_bound)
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
                        add_field_to_datum(Iceberg::f_partitions);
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
        else if (delete_manifest.serialized_partition_summary)
        {
            auto & partitions_field = entry.field(Iceberg::f_partitions);
            partitions_field.selectBranch(1);
            auto & summaries = partitions_field.value<avro::GenericArray>();
            auto summary_schema = summaries.schema()->leafAt(0);
            for (const auto & field_summary : *delete_manifest.serialized_partition_summary)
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
