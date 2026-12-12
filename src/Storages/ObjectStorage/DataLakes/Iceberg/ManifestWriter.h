#pragma once

#include "config.h"

#if USE_AVRO

#include <optional>
#include <variant>
#include <vector>

#include <Core/Block_fwd.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataFileStatistics.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>

#include <Poco/JSON/Object.h>

#include <GenericDatum.hh>

namespace DB
{

/// Per-file column statistics carried over verbatim from a source manifest entry during a manifest-only rewrite.
struct DataFileColumnStatistics
{
    std::vector<std::pair<Int32, Int64>> column_sizes;
    std::vector<std::pair<Int32, Int64>> value_counts;
    std::vector<std::pair<Int32, Int64>> null_value_counts;
    std::vector<std::pair<Int32, Int64>> nan_value_counts;
    std::vector<std::pair<Int32, String>> lower_bounds;
    std::vector<std::pair<Int32, String>> upper_bounds;
    std::optional<std::vector<Int64>> split_offsets;
};

/// Per-file manifest-entry lineage (`added_snapshot_id`, data `sequence_number` and `file_sequence_number`) carried over for a manifest-only rewrite.
struct DataFileEntryLineage
{
    std::optional<Int64> added_snapshot_id;
    std::optional<Int64> sequence_number;
    std::optional<Int64> file_sequence_number;
    /// The entry is written as DELETED by the new snapshot, keeping the sequence numbers above.
    bool deleted = false;
};

struct DeletionVectorLocation
{
    Iceberg::IcebergPathFromMetadata referenced_data_file;
    Int64 content_offset = 0;
    Int64 content_size_in_bytes = 0;
};

/// The manifest-list `partitions` field summary of one manifest, accumulated over the partition tuples of its entries.
class ManifestPartitionSummary
{
public:
    struct FieldSummary
    {
        DataTypePtr type;
        bool contains_null = false;
        bool contains_nan = false;
        /// A value whose type has no Iceberg single-value serialization was seen, so no bounds can be published.
        bool bounds_unavailable = false;
        std::optional<Field> lower_bound;
        std::optional<Field> upper_bound;
    };

    explicit ManifestPartitionSummary(const DataTypes & partition_types);

    void add(const Row & partition_value);

    [[nodiscard]] const std::vector<FieldSummary> & getFields() const { return fields; }

private:
    std::vector<FieldSummary> fields;
};

/// The Iceberg single-value serialization of `field`.
std::vector<uint8_t> dumpFieldToBytes(const Field & field, DataTypePtr type);

/// Whether `Iceberg::ManifestEntry::serialize` can write the partition value. Manifests written by other engines can hold
/// values it cannot.
bool canWritePartitionValue(const Field & value);

}

namespace DB::Iceberg
{

class Manifest;

/// One file of a manifest.
struct ManifestEntry
{
    IcebergPathFromMetadata path;
    UInt64 record_count = 0;
    UInt64 file_size_in_bytes = 0;
    Row partition_value;
    /// Empty for the format of the manifest.
    String file_format = {};
    std::optional<Int32> sort_order_id = std::nullopt;
    /// Computed by the writer of the file (null for none), or copied verbatim from the manifest the file is carried over from.
    std::variant<const DataFileStatistics *, DataFileColumnStatistics> statistics = static_cast<const DataFileStatistics *>(nullptr);
    /// Unset if the snapshot adds the file. Otherwise the file stays `EXISTING` with the lineage of the snapshot that added it.
    std::optional<DataFileEntryLineage> existing_lineage = std::nullopt;
    /// Set for a deletion vector, which is a blob of the Puffin file `path`.
    std::optional<DeletionVectorLocation> deletion_vector = std::nullopt;

    /// Fills `record`, a `manifest_entry` of the Avro schema of `manifest`, for the snapshot `snapshot_id`.
    void serialize(avro::GenericRecord & record, const Manifest & manifest, Int32 format_version, Int64 snapshot_id) const;
};

/// The partition spec a manifest is written with.
struct ManifestPartitioning
{
    Int64 spec_id = 0;
    Poco::JSON::Object::Ptr spec;
    std::vector<String> columns;
    DataTypes types;
};

/// A manifest file written by a snapshot.
class Manifest
{
public:
    /// `sample_block` holds the columns of the files whose statistics their writer computed.
    Manifest(
        IcebergPathFromMetadata path_,
        FileContentType content_type_,
        ManifestPartitioning partitioning_,
        String format_,
        SharedHeader sample_block_,
        bool with_partition_summary);

    void addEntry(ManifestEntry entry);

    /// Stamps the added entries with the lineage of the snapshot that added the manifest, which may already be expired,
    /// instead of the snapshot that writes it.
    void setAddedEntriesLineage(Int64 snapshot_id, Int64 sequence_number);

    /// The schema of the Avro `schema` header; the current schema of the table if unset.
    void setSchema(const Poco::JSON::Object::Ptr & schema_);

    /// `snapshot` is the snapshot of `metadata` that writes the manifest.
    void write(WriteBuffer & buf, const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & snapshot) const;
    void writeToObjectStorage(
        const ObjectStoragePtr & object_storage,
        const IcebergPathResolver & path_resolver,
        const Poco::JSON::Object::Ptr & metadata,
        const Poco::JSON::Object::Ptr & snapshot,
        const WriteSettings & write_settings);

    [[nodiscard]] const IcebergPathFromMetadata & getPath() const { return path; }
    /// Known after `writeToObjectStorage`.
    [[nodiscard]] Int64 getSize() const { return size; }
    [[nodiscard]] FileContentType getContentType() const { return content_type; }
    [[nodiscard]] const ManifestPartitioning & getPartitioning() const { return partitioning; }
    [[nodiscard]] const String & getFormat() const { return format; }
    [[nodiscard]] const SharedHeader & getSampleBlock() const { return sample_block; }
    [[nodiscard]] std::optional<Int64> getAddedEntriesSequenceNumber() const { return added_entries_sequence_number; }
    [[nodiscard]] const std::vector<ManifestEntry> & getEntries() const { return entries; }
    /// Unset if the manifest was created without one.
    [[nodiscard]] const std::optional<ManifestPartitionSummary> & getPartitionSummary() const { return partition_summary; }

    [[nodiscard]] Int64 getAddedFilesCount() const { return added_files_count; }
    [[nodiscard]] Int64 getAddedRowsCount() const { return added_rows_count; }
    [[nodiscard]] Int64 getExistingFilesCount() const { return existing_files_count; }
    [[nodiscard]] Int64 getExistingRowsCount() const { return existing_rows_count; }
    [[nodiscard]] Int64 getDeletedFilesCount() const { return deleted_files_count; }
    [[nodiscard]] Int64 getDeletedRowsCount() const { return deleted_rows_count; }
    /// The minimum data sequence number of the existing entries; unset if there are none.
    [[nodiscard]] std::optional<Int64> getMinExistingSequenceNumber() const { return min_existing_sequence_number; }

private:
    IcebergPathFromMetadata path;
    FileContentType content_type;
    ManifestPartitioning partitioning;
    String format;
    SharedHeader sample_block;
    Poco::JSON::Object::Ptr schema;
    std::optional<Int64> added_entries_snapshot_id;
    std::optional<Int64> added_entries_sequence_number;

    std::vector<ManifestEntry> entries;
    std::optional<ManifestPartitionSummary> partition_summary;
    Int64 added_files_count = 0;
    Int64 added_rows_count = 0;
    Int64 existing_files_count = 0;
    Int64 existing_rows_count = 0;
    Int64 deleted_files_count = 0;
    Int64 deleted_rows_count = 0;
    std::optional<Int64> min_existing_sequence_number;

    Int64 size = 0;
};

/// Sets a field of an Iceberg Avro record, whether the field is optional (a `["null", T]` union) or not.
void setVersionedField(avro::GenericRecord & rec, const auto & value, const String & field_name)
{
    size_t field_index = rec.fieldIndex(field_name);
    const avro::NodePtr & field_schema = rec.schema()->leafAt(static_cast<UInt32>(field_index));

    if (field_schema->type() == avro::AVRO_UNION)
    {
        avro::GenericUnion field(field_schema);
        field.selectBranch(1);
        field.datum() = avro::GenericDatum(value);
        rec.fieldAt(field_index) = avro::GenericDatum(field_schema, field);
    }
    else
    {
        rec.fieldAt(field_index) = avro::GenericDatum(value);
    }
}

void setVersionedFieldNull(avro::GenericRecord & rec, const String & field_name);

template <typename T>
void setVersionedField(avro::GenericRecord & rec, const std::optional<T> & value, const String & field_name)
{
    if (value)
        setVersionedField(rec, *value, field_name);
    else
        setVersionedFieldNull(rec, field_name);
}

}

#endif
