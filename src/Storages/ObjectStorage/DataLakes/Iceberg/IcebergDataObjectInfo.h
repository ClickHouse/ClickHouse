#pragma once
#include "config.h"

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/IObjectIterator.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/DeletionVectorObject.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/EqualityDeleteObject.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteObject.h>

#include <Core/Field.h>
#include <Core/Names.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <base/types.h>

#include <functional>


namespace DB::Iceberg
{

String computePartitionId(const Row & partition_key_value);


/// An identity-partition value from a manifest, with the reader header columns it may be injected into.
struct IdentityPartitionColumn
{
    /// Dot-joined full name of the Iceberg field.
    String name;
    /// Header column name plus the tuple element path inside it; an empty path means the whole column.
    /// A name the schema does not uniquely identify is not listed.
    std::vector<std::pair<String, Names>> injection_sites;
    Field value;
};


struct IcebergObjectSerializableInfo
{
    IcebergPathFromMetadata data_object_file_path_key;
    Int32 underlying_format_read_schema_id{};
    Int32 schema_id_relevant_to_iterator{};
    Int64 sequence_number{};
    String file_format;
    String manifest_file;
    String partition_id;
    std::vector<Iceberg::PositionDeleteObject> position_deletes_objects;
    /// A deletion vector replaces all position delete files, so when present `position_deletes_objects` is empty.
    std::optional<Iceberg::DeletionVectorObject> deletion_vector;
    std::vector<Iceberg::EqualityDeleteObject> equality_deletes_objects;
    std::optional<Int64> record_count;
    std::optional<Int64> file_size_in_bytes;
    std::optional<UInt64> first_row_id;
    std::vector<IdentityPartitionColumn> identity_partition_columns;

    [[nodiscard]] bool hasPositionDeletes() const { return deletion_vector.has_value() || !position_deletes_objects.empty(); }

    void serializeForClusterFunctionProtocol(WriteBuffer & out, size_t protocol_version) const;
    void deserializeForClusterFunctionProtocol(ReadBuffer & in, size_t protocol_version);

private:
    void checkVersion(size_t protocol_version) const;
};

}

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <base/defines.h>


namespace DB
{

class ISimpleTransform;

struct FormatParserSharedResources;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;

struct IcebergDataObjectInfo : public ObjectInfo, std::enable_shared_from_this<IcebergDataObjectInfo>
{
    using IcebergDataObjectInfoPtr = std::shared_ptr<IcebergDataObjectInfo>;

    /// Full path to the data object file
    /// It is used to filter position deletes objects by data file path.
    /// It is also used to create a filter for the data object in the position delete transform.
    explicit IcebergDataObjectInfo(
        Iceberg::ProcessedManifestFileEntryPtr data_manifest_file_entry_,
        const String & resolved_storage_path_,
        Int32 schema_id_relevant_to_iterator_,
        std::vector<Iceberg::IdentityPartitionColumn> identity_partition_columns_);

    explicit IcebergDataObjectInfo(const RelativePathWithMetadata & path_);
    explicit IcebergDataObjectInfo(const RelativePathWithMetadata & path_, const Iceberg::IcebergObjectSerializableInfo & info_);

    std::shared_ptr<ISimpleTransform> getPositionDeleteTransformer(
        ObjectStoragePtr object_storage,
        const Iceberg::IcebergPathResolver & path_resolver,
        const SharedHeader & header,
        const std::optional<FormatSettings> & format_settings,
        FormatParserSharedResourcesPtr parser_shared_resources,
        ContextPtr context_);

    /// Whether the position deletes of this file are applied by `IcebergStreamingPositionDeleteTransform`,
    /// which requires the rows of the data file and of its delete files in order of increasing row number.
    bool usesStreamingPositionDeletes(const ContextPtr & context_) const;

    std::optional<String> getFileFormat() const override { return info.file_format; }

    VectorWithMemoryTracking<UInt64> getSplitOffsetsHint() const override { return split_offsets; }

    std::shared_ptr<ObjectInfo> clone() const override { return std::make_shared<IcebergDataObjectInfo>(*this); }

    std::optional<size_t> getFileSizeHint() const override
    {
        if (info.file_size_in_bytes.has_value() && *info.file_size_in_bytes > 0)
            return static_cast<size_t>(*info.file_size_in_bytes);
        return std::nullopt;
    }

    std::optional<size_t> getNumRowsHint() const override
    {
        if (info.record_count.has_value() && *info.record_count >= 0)
            return static_cast<size_t>(*info.record_count);
        return std::nullopt;
    }

    /// Attach a V2 position delete file (Parquet). `this_file_only`: see `PositionDeleteScope::ThisFile`.
    void addPositionDeleteFile(
        const Iceberg::ProcessedManifestFileEntryPtr & position_delete_file, const String & resolved_storage_path, bool this_file_only);

    /// Attach a V3 deletion vector (a blob inside a Puffin file).
    void addDeletionVector(const Iceberg::ProcessedManifestFileEntryPtr & deletion_vector, const String & resolved_storage_path);

    void addEqualityDeleteObject(const Iceberg::ProcessedManifestFileEntryPtr & equality_delete_object, const String & resolved_storage_path);
    Iceberg::IcebergObjectSerializableInfo info;
    /// Makes the object metadata of a position delete file of this data file from the table records. Returns nothing
    /// unless the source reads the data file itself without an object metadata request.
    std::function<std::optional<ObjectMetadata>(const Iceberg::PositionDeleteObject &)> position_delete_metadata_from_table
        = [](const Iceberg::PositionDeleteObject &) { return std::optional<ObjectMetadata>(); };

    VectorWithMemoryTracking<UInt64> split_offsets;
};

using IcebergDataObjectInfoPtr = std::shared_ptr<IcebergDataObjectInfo>;
}

#endif
