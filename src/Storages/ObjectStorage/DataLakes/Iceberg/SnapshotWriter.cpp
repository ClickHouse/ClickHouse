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

#if USE_AVRO_RUST
#include <Processors/Formats/Impl/Avro/AvroRustSchema.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <limits>
#endif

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

namespace DB::Iceberg
{

// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
// Clang analyzer wrongly thinks the avro GenericDatum value can be uninitialized.

#if USE_AVRO_RUST
namespace
{

/// The Avro datum of the writer's schema `schema` that holds `value`, a field of a manifest list the reader decoded.
avro::GenericDatum makeDatumFromField(const avro::NodePtr & schema, const Field & value, const String & field_name)
{
    switch (schema->type())
    {
        case avro::AVRO_INT:
        {
            const Int64 integer = value.safeGet<Int64>();
            if (integer < std::numeric_limits<Int32>::min() || integer > std::numeric_limits<Int32>::max())
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Iceberg manifest list field '{}' has value {} that does not fit an `int`",
                    field_name,
                    integer);
            return avro::GenericDatum(static_cast<Int32>(integer));
        }
        case avro::AVRO_LONG:
            return avro::GenericDatum(value.safeGet<Int64>());
        case avro::AVRO_BOOL:
            return avro::GenericDatum(value.safeGet<UInt64>() != 0);
        case avro::AVRO_BYTES:
        {
            const String & bytes = value.safeGet<String>();
            return avro::GenericDatum(std::vector<uint8_t>(bytes.begin(), bytes.end()));
        }
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Iceberg manifest list field '{}' is written as Avro type {}, copying a value into it is not supported",
                field_name,
                avro::toString(schema->type()));
    }
}

/// Sets the field `field_name` of a record of the writer's schema to the decoded `value`, whether the field is a plain
/// type or a `["null", T]` union there. The datum is built from the writer's schema, so it does not matter how the
/// file the value comes from declared the field.
void setFieldFromValue(avro::GenericRecord & rec, const String & field_name, const Field & value)
{
    const size_t field_index = rec.fieldIndex(field_name);
    const avro::NodePtr & field_schema = rec.schema()->leafAt(static_cast<UInt32>(field_index));
    const bool is_union = field_schema->type() == avro::AVRO_UNION;

    if (value.isNull())
    {
        if (!is_union)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg manifest list field '{}' is null, but it is required",
                field_name);
        setVersionedFieldNull(rec, field_name);
    }
    else if (is_union)
    {
        avro::GenericUnion field(field_schema);
        field.selectBranch(1);
        field.datum() = makeDatumFromField(field_schema->leafAt(1), value, field_name);
        rec.fieldAt(field_index) = avro::GenericDatum(field_schema, field);
    }
    else
    {
        rec.fieldAt(field_index) = makeDatumFromField(field_schema, value, field_name);
    }
}

/// The manifest list of the parent snapshot, read through `AvroForIcebergDeserializer`, whose entries are copied into the
/// new manifest list. A field is judged by the kind of the Avro type of its value as the schema of the file declares it,
/// as the legacy `avro::GenericDatum::type` reader did, and not by the ClickHouse type of its column, which has already
/// coalesced `bytes` with `string`, nor by the union around it: a field written as `["null", T]` is accepted where `T` is
/// required as long as the value is not null.
class ParentManifestList
{
public:
    ParentManifestList(const AvroForIcebergDeserializer & entries_, const String & path_) : entries(entries_), path(path_) {}

    [[nodiscard]] size_t rows() const { return entries.rows(); }
    [[nodiscard]] bool has(const String & field_name) const { return entries.hasPath(field_name); }
    [[nodiscard]] Field value(size_t row, const String & field_name) const { return entries.getValueFromRowByName(row, field_name); }
    /// Whether the top level `field_name` of the row is an Avro null, which `value` cannot tell from an empty array.
    [[nodiscard]] bool isNull(size_t row, const String & field_name) const { return entries.isNullInRow(row, field_name); }

    /// The value of a field that has to exist, not be null and be of the Avro kind `expected_kind` (`expected_name` in the
    /// error message).
    Field required(size_t row, const String & field_name, AvroKind expected_kind, const char * expected_name) const
    {
        if (!has(field_name))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Manifest list {} entry is missing required field '{}'", path, field_name);

        const auto kind = entries.getAvroKindOfField(field_name);
        if (!kind || *kind != static_cast<UInt8>(expected_kind))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Manifest list {} field '{}' has Avro type {}, but type {} is required",
                path,
                field_name,
                kind ? AvroRust::kindName(*kind) : "unknown",
                expected_name);

        Field result = value(row, field_name);
        if (result.isNull())
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Manifest list {} field '{}' has Avro type null, but type {} is required",
                path,
                field_name,
                expected_name);
        return result;
    }

private:
    const AvroForIcebergDeserializer & entries;
    const String & path;
};

/// Copies the `partitions` field of an entry of the parent manifest list, which has three states that are kept apart:
/// a null `partitions` stays null, as for an unpartitioned table; an empty array that is not null is written as an array of
/// no summaries; an array with summaries is copied summary by summary. The column of `partitions` holds an empty array for
/// a null, so the null is told from the value of the row before its subfields are read.
/// A `contains_nan` or a bound that is null stays null.
void copyPartitionSummaries(const ParentManifestList & list, size_t row, avro::GenericRecord & entry)
{
    /// An entry that is written without the field is null, as it is for the entries of the writer that have no summaries.
    if (!list.has(Iceberg::f_partitions) || list.isNull(row, Iceberg::f_partitions))
        return;

    auto get_array = [&](const String & path) -> Array
    {
        if (!list.has(path))
            return {};
        auto value = list.value(row, path);
        return value.getType() == Field::Types::Array ? value.safeGet<Array>() : Array{};
    };

    const Array contains_null = get_array(Iceberg::c_partitions_contains_null);
    const Array contains_nan = get_array(Iceberg::c_partitions_contains_nan);
    const Array lower_bounds = get_array(Iceberg::c_partitions_lower_bound);
    const Array upper_bounds = get_array(Iceberg::c_partitions_upper_bound);

    /// Selecting the array branch also for no summaries keeps an empty `partitions` from becoming a null.
    auto & partitions_field = entry.field(Iceberg::f_partitions);
    partitions_field.selectBranch(1);
    auto & summaries = partitions_field.value<avro::GenericArray>();
    const auto summary_schema = summaries.schema()->leafAt(0);
    for (size_t i = 0; i < contains_null.size(); ++i)
    {
        avro::GenericDatum summary_datum(summary_schema);
        auto & summary = summary_datum.value<avro::GenericRecord>();
        summary.field(Iceberg::f_contains_null) = avro::GenericDatum(contains_null[i].safeGet<UInt64>() != 0);
        if (i < contains_nan.size() && !contains_nan[i].isNull())
        {
            auto & contains_nan_field = summary.field(Iceberg::f_contains_nan);
            contains_nan_field.selectBranch(1);
            contains_nan_field.value<bool>() = contains_nan[i].safeGet<UInt64>() != 0;
        }
        auto set_bound = [&](const String & field_name, const Array & bounds)
        {
            if (i >= bounds.size() || bounds[i].isNull())
                return;
            const String & bound = bounds[i].safeGet<String>();
            auto & bound_field = summary.field(field_name);
            bound_field.selectBranch(1);
            bound_field.value<std::vector<uint8_t>>() = std::vector<uint8_t>(bound.begin(), bound.end());
        };
        set_bound(Iceberg::f_lower_bound, lower_bounds);
        set_bound(Iceberg::f_upper_bound, upper_bounds);
        summaries.value().push_back(summary_datum);
    }
}
}
#endif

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
#if USE_AVRO_RUST
                /// The parent manifest list is read in bounded batches, typed, and its entries are copied by value into the writer's schema.
                forEachAvroMetadataBatch(
                    resolved_manifest_list_path,
                    object_storage,
                    context,
                    "IcebergWrites",
                    [&](const AvroForIcebergDeserializer & old_manifest_list)
                    {
                        const ParentManifestList old_entries(old_manifest_list, resolved_manifest_list_path);
                        for (size_t row = 0; row < old_entries.rows(); ++row)
                        {
                            const String old_manifest_path
                                = old_entries.required(row, Iceberg::f_manifest_path, AVRO_KIND_STRING, "string").safeGet<String>();

                            /// When a path filter is supplied, copy only the matching entries.
                            if (carried_over_parent_manifests && !carried_over_parent_manifests->contains(old_manifest_path))
                                continue;
                            avro::GenericDatum new_datum(schema.root());
                            avro::GenericRecord & new_entry = new_datum.value<avro::GenericRecord>();

                            auto copy_required_field = [&](const String & field_name, AvroKind expected_kind, const char * expected_name)
                            {
                                setFieldFromValue(new_entry, field_name, old_entries.required(row, field_name, expected_kind, expected_name));
                            };

                            new_entry.field(f_manifest_path) = old_manifest_path;
                            copy_required_field(Iceberg::f_manifest_length, AVRO_KIND_LONG, "long");
                            copy_required_field(Iceberg::f_partition_spec_id, AVRO_KIND_INT, "int");
                            /// iceberg-spark changed `f_added_snapshot_id` from 'null, long' to 'long' (apache/iceberg#11626); rewrite with the new schema in case we read the old type.
                            if (old_entries.has(Iceberg::f_added_snapshot_id))
                                new_entry.field(f_added_snapshot_id)
                                    = old_entries.required(row, Iceberg::f_added_snapshot_id, AVRO_KIND_LONG, "non-null long").safeGet<Int64>();
                            else
                                /// This only happens when we read data written by a old version of iceberg, which violates the spec of iceberg.
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} has null value for field '{}', but it is required",
                                    resolved_manifest_list_path,
                                    Iceberg::f_added_snapshot_id);
                            auto add_field_to_datum = [&](const String & field)
                            {
                                if (old_entries.has(field))
                                    setFieldFromValue(new_entry, field, old_entries.value(row, field));
                            };
                            /// Each count is rebuilt in the shape of the new list, as in the legacy branch. Iceberg
                            /// Java before 1.5 names the file counts `added_data_files_count` and so on.
                            auto copy_count = [&](const String & field, const char * old_name, AvroKind kind, const char * kind_name)
                            {
                                String source = field;
                                if (!old_entries.has(source) && old_name)
                                    source = old_name;
                                if (!old_entries.has(source) || old_entries.value(row, source).isNull())
                                {
                                    if (version > 1)
                                        throw Exception(
                                            ErrorCodes::NOT_IMPLEMENTED,
                                            "Cannot carry manifest {} of manifest list {} over into a format-version {} manifest list: "
                                            "it has no '{}', and recomputing it from the manifest is not supported",
                                            old_manifest_path,
                                            resolved_manifest_list_path,
                                            version,
                                            field);
                                    return;
                                }
                                const Field value = old_entries.required(row, source, kind, kind_name);
                                if (kind == AVRO_KIND_INT)
                                    setVersionedField(new_entry, value.safeGet<Int32>(), field);
                                else
                                    setVersionedField(new_entry, value.safeGet<Int64>(), field);
                            };
                            copy_count(Iceberg::f_added_files_count, Iceberg::f_added_data_files_count, AVRO_KIND_INT, "int");
                            copy_count(Iceberg::f_existing_files_count, Iceberg::f_existing_data_files_count, AVRO_KIND_INT, "int");
                            copy_count(Iceberg::f_deleted_files_count, Iceberg::f_deleted_data_files_count, AVRO_KIND_INT, "int");
                            copy_count(Iceberg::f_added_rows_count, nullptr, AVRO_KIND_LONG, "long");
                            copy_count(Iceberg::f_existing_rows_count, nullptr, AVRO_KIND_LONG, "long");
                            copy_count(Iceberg::f_deleted_rows_count, nullptr, AVRO_KIND_LONG, "long");
                            copyPartitionSummaries(old_entries, row, new_entry);
                            add_field_to_datum(Iceberg::f_key_metadata);
                            /// v2 and v3 share the manifest-list schema, so these fields exist for both.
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
                                const bool has_first_row_id = old_entries.has(Iceberg::f_manifest_first_row_id)
                                    && !old_entries.value(row, Iceberg::f_manifest_first_row_id).isNull();
                                const bool is_data_manifest = !old_entries.has(Iceberg::f_content)
                                    || old_entries.required(row, Iceberg::f_content, AVRO_KIND_INT, "int").safeGet<Int64>()
                                        == static_cast<Int32>(Iceberg::ManifestFileContentType::DATA);
                                if (!has_first_row_id && is_data_manifest)
                                {
                                    const Int64 added_rows
                                        = old_entries.required(row, Iceberg::f_added_rows_count, AVRO_KIND_LONG, "long").safeGet<Int64>();
                                    const Int64 existing_rows
                                        = old_entries.required(row, Iceberg::f_existing_rows_count, AVRO_KIND_LONG, "long").safeGet<Int64>();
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
                        }
                    });
#else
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
#endif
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
