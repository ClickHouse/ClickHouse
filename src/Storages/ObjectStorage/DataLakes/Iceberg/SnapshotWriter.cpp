#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>

#include <algorithm>

#include <random>

#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroFileReader.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroFileWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroSchema.h>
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

/// The summary of a rewritten manifest without added entries is the one of its source manifest.
static std::optional<PartitionFieldSummaries> getManifestListPartitionSummary(const Manifest & manifest)
{
    if (const auto & summary = manifest.getPartitionSummary())
        return summary->serialize();
    return manifest.getSourcePartitionSummary();
}

/// Writes the `partitions` field summary of one manifest-list entry; readers use its bounds to skip whole manifests.
static void writePartitionSummary(const AvroRecord & entry, const PartitionFieldSummaries & partition_summary)
{
    auto & summaries = entry.emplace<avro::GenericArray>(Iceberg::f_partitions);
    auto summary_schema = summaries.schema()->leafAt(0);
    for (const auto & field_summary : partition_summary)
    {
        avro::GenericDatum summary_datum(summary_schema);
        const AvroRecord summary(summary_datum.value<avro::GenericRecord>(), entry.getFile());
        summary.set(Iceberg::f_contains_null, field_summary.contains_null);
        /// NaN float/double partition values are recorded via `contains_nan`, never as ordered bounds.
        if (field_summary.contains_nan)
            summary.set(Iceberg::f_contains_nan, true);
        if (field_summary.lower_bound && field_summary.upper_bound)
        {
            summary.set(Iceberg::f_lower_bound, std::vector<uint8_t>(field_summary.lower_bound->begin(), field_summary.lower_bound->end()));
            summary.set(Iceberg::f_upper_bound, std::vector<uint8_t>(field_summary.upper_bound->begin(), field_summary.upper_bound->end()));
        }
        summaries.value().push_back(summary_datum);
    }
}

ManifestListEntry::ManifestListEntry(const Manifest & manifest)
    : path(manifest.getPath())
    , size(manifest.getSize())
    , partition_spec_id(manifest.getPartitioning().spec_id)
    , content_type(manifest.getContentType())
    , partition_summary(getManifestListPartitionSummary(manifest))
    , added_files_count(manifest.getAddedFilesCount())
    , added_rows_count(manifest.getAddedRowsCount())
    , existing_files_count(manifest.getExistingFilesCount())
    , existing_rows_count(manifest.getExistingRowsCount())
    , deleted_files_count(manifest.getDeletedFilesCount())
    , deleted_rows_count(manifest.getDeletedRowsCount())
    , min_sequence_number(manifest.getMinSequenceNumber())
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

void Snapshot::carryOverParentManifests(std::optional<std::unordered_set<String>> paths)
{
    carry_over_parent_manifests = true;
    carried_over_parent_manifests = std::move(paths);
}

void Snapshot::writeManifestList(
    WriteBuffer & buf, const ObjectStoragePtr & object_storage, const IcebergPathResolver & path_resolver, const ContextPtr & context)
{
    /// Only data files get row ids.
    const bool manifest_rewrite = std::ranges::any_of(
        manifests, [](const auto & manifest) { return manifest.content_type == FileContentType::DATA && manifest.keepsLineage(); });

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

    AvroFileWriter writer(buf, schema_representation);
    writer.setHeader(Iceberg::f_format_version, std::to_string(version));
    const String manifest_list_file = manifest_list_path.serialize();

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
                AvroFileReader reader(resolved_manifest_list_path, object_storage, context);
                while (reader.next())
                {
                    const ConstAvroRecord old_entry(reader.getDatum().value<avro::GenericRecord>(), resolved_manifest_list_path);
                    const auto & old_manifest_path = old_entry.get<String>(Iceberg::f_manifest_path);

                    /// When a path filter is supplied, copy only the matching entries.
                    if (carried_over_parent_manifests && !carried_over_parent_manifests->contains(old_manifest_path))
                        continue;
                    auto new_datum = writer.makeDatum();
                    const AvroRecord new_entry(new_datum.value<avro::GenericRecord>(), manifest_list_file);

                    new_entry.set(Iceberg::f_manifest_path, old_manifest_path);
                    new_entry.set(Iceberg::f_manifest_length, old_entry.get<Int64>(Iceberg::f_manifest_length));
                    new_entry.set(Iceberg::f_partition_spec_id, old_entry.get<Int32>(Iceberg::f_partition_spec_id));
                    /// iceberg-spark changed `f_added_snapshot_id` from 'null, long' to 'long' (apache/iceberg#11626); rewrite with
                    /// the new schema in case we read the old type. A null value only comes from an old version of Iceberg, which
                    /// violates the spec.
                    new_entry.set(Iceberg::f_added_snapshot_id, old_entry.get<Int64>(Iceberg::f_added_snapshot_id));
                    auto add_field_to_datum = [&](const String & field)
                    {
                        if (old_entry.hasField(field))
                            new_entry.getRaw().field(field) = old_entry.getRaw().field(field);
                    };
                    /// v1 lists hold the counts as `["null", T]` unions and avro-cpp encodes a datum by its own union-ness, so each
                    /// count is rebuilt in the new list's shape. Iceberg Java < 1.5 names the file counts `added_data_files_count` etc.
                    auto copy_count = [&]<typename T>(const String & field, const char * old_name)
                    {
                        String source = field;
                        if (!old_entry.hasField(source) && old_name)
                            source = old_name;
                        if (old_entry.isNull(source))
                        {
                            if (version > 1)
                                throw Exception(
                                    ErrorCodes::NOT_IMPLEMENTED,
                                    "Cannot carry manifest {} of manifest list {} over into a format-version {} manifest list: it has "
                                    "no '{}', and recomputing it from the manifest is not supported",
                                    old_manifest_path,
                                    resolved_manifest_list_path,
                                    version,
                                    field);
                            return;
                        }
                        new_entry.set(field, old_entry.get<T>(source));
                    };
                    copy_count.operator()<Int32>(Iceberg::f_added_files_count, Iceberg::f_added_data_files_count);
                    copy_count.operator()<Int32>(Iceberg::f_existing_files_count, Iceberg::f_existing_data_files_count);
                    copy_count.operator()<Int32>(Iceberg::f_deleted_files_count, Iceberg::f_deleted_data_files_count);
                    copy_count.operator()<Int64>(Iceberg::f_added_rows_count, nullptr);
                    copy_count.operator()<Int64>(Iceberg::f_existing_rows_count, nullptr);
                    copy_count.operator()<Int64>(Iceberg::f_deleted_rows_count, nullptr);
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
                        const bool is_data_manifest = !old_entry.hasField(Iceberg::f_content)
                            || old_entry.get<Int32>(Iceberg::f_content) == static_cast<Int32>(Iceberg::ManifestFileContentType::DATA);
                        if (old_entry.isNull(Iceberg::f_manifest_first_row_id) && is_data_manifest)
                        {
                            const Int64 added_rows = old_entry.get<Int64>(Iceberg::f_added_rows_count);
                            const Int64 existing_rows = old_entry.get<Int64>(Iceberg::f_existing_rows_count);
                            Int64 manifest_rows = 0;
                            if (added_rows < 0 || existing_rows < 0 || common::addOverflow(added_rows, existing_rows, manifest_rows))
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} entry has invalid row counts ({} added, {} existing), cannot assign row ids to it",
                                    resolved_manifest_list_path,
                                    added_rows,
                                    existing_rows);
                            new_entry.set(Iceberg::f_manifest_first_row_id, reserve_row_ids(manifest_rows));
                        }
                    }
                    writer.write(new_datum);
                }
                break;
            }
        }
    }

    for (const auto & manifest : manifests)
    {
        auto entry_datum = writer.makeDatum();
        const AvroRecord entry(entry_datum.value<avro::GenericRecord>(), manifest_list_file);

        entry.set(Iceberg::f_manifest_path, manifest.path.serialize());
        entry.set(Iceberg::f_manifest_length, manifest.size);
        entry.set(Iceberg::f_partition_spec_id, static_cast<Int32>(manifest.partition_spec_id));
        if (version > 1)
        {
            entry.set(Iceberg::f_content, static_cast<Int32>(manifest.content_type));
            const Int64 new_sequence_number = snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
            entry.set(Iceberg::f_sequence_number, manifest.sequence_number.value_or(new_sequence_number));
            entry.set(Iceberg::f_min_sequence_number, manifest.min_sequence_number.value_or(new_sequence_number));
        }
        entry.set(Iceberg::f_added_snapshot_id, manifest.added_snapshot_id.value_or(snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id)));

        entry.set(Iceberg::f_added_files_count, static_cast<Int32>(manifest.added_files_count));
        entry.set(Iceberg::f_existing_files_count, static_cast<Int32>(manifest.existing_files_count));
        entry.set(Iceberg::f_deleted_files_count, static_cast<Int32>(manifest.deleted_files_count));
        entry.set(Iceberg::f_added_rows_count, manifest.added_rows_count);
        entry.set(Iceberg::f_existing_rows_count, manifest.existing_rows_count);
        entry.set(Iceberg::f_deleted_rows_count, manifest.deleted_rows_count);

        /// Only data files get row ids, so a delete manifest leaves the field null.
        if (version > 2 && manifest.content_type == Iceberg::FileContentType::DATA)
            entry.set(Iceberg::f_manifest_first_row_id, reserve_row_ids(manifest.added_rows_count));

        if (manifest.partition_summary)
            writePartitionSummary(entry, *manifest.partition_summary);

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
