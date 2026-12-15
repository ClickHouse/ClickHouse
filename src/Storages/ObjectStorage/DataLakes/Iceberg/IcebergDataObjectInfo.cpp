#include <Core/ProtocolDefines.h>
#include "config.h"

#include <Core/Field.h>
#include <Common/FieldVisitorToString.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataFileMinMaxStatistics.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Common/Exception.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int UNKNOWN_PROTOCOL;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}


using namespace DB::Iceberg;

namespace DB
{

namespace Setting
{
extern const SettingsBool use_roaring_bitmap_iceberg_positional_deletes;
};

namespace Iceberg
{
String computePartitionId(const Row & partition_key_value)
{
    if (partition_key_value.empty())
        return {};
    String result;
    for (const auto & val : partition_key_value)
    {
        if (!result.empty())
            result += '_';
        result += applyVisitor(FieldVisitorToString{}, val);
    }
    return result;
}
}

#if USE_AVRO

IcebergDataObjectInfo::IcebergDataObjectInfo(
    Iceberg::ProcessedManifestFileEntryPtr data_manifest_file_entry_,
    const String & resolved_storage_path_,
    Int32 schema_id_relevant_to_iterator_,
    std::vector<std::pair<String, Field>> identity_partition_columns_)
    : ObjectInfo(RelativePathWithMetadata(resolved_storage_path_))
    , info{
          data_manifest_file_entry_->parsed_entry->file_path_key,
          data_manifest_file_entry_->resolved_schema_id,
          schema_id_relevant_to_iterator_,
          data_manifest_file_entry_->sequence_number,
          data_manifest_file_entry_->parsed_entry->file_format,
          /* manifest_file */ data_manifest_file_entry_->manifest_file_path,
          /* partition_id */ Iceberg::computePartitionId(data_manifest_file_entry_->normalized_partition_key_value),
          /* position_deletes_objects */ {},
          /* deletion_vector */ std::nullopt,
          /* equality_deletes_objects */ {},
          data_manifest_file_entry_->parsed_entry->record_count,
          data_manifest_file_entry_->parsed_entry->file_size_in_bytes,
          data_manifest_file_entry_->first_row_id,
          std::move(identity_partition_columns_)}
{
    if (data_manifest_file_entry_->parsed_entry->split_offsets.has_value())
        for (Int64 offset : *data_manifest_file_entry_->parsed_entry->split_offsets)
            if (offset >= 0)
                split_offsets.push_back(static_cast<UInt64>(offset));
}

IcebergDataObjectInfo::IcebergDataObjectInfo(const RelativePathWithMetadata & path_)
    : ObjectInfo(path_)
{
}

void IcebergDataObjectInfo::setManifestEntryForStatistics(
    Iceberg::ProcessedManifestFileEntryPtr manifest_entry_,
    std::shared_ptr<Iceberg::IcebergSchemaProcessor> schema_processor_,
    std::shared_ptr<const IcebergNameMapping> name_mapping_)
{
    manifest_entry = std::move(manifest_entry_);
    schema_processor = std::move(schema_processor_);
    name_mapping = std::move(name_mapping_);
}

std::optional<MinMaxCountStatistics> IcebergDataObjectInfo::getMinMaxCountStatisticsFromManifest(const MinMaxCountColumns & columns) const
{
    if (!manifest_entry || !schema_processor)
        return {};

    auto requested_columns = Iceberg::getRequestedMinMaxCountColumns(columns, *schema_processor, info.schema_id_relevant_to_iterator);
    if (!requested_columns)
        return {};

    std::optional<UnorderedSetWithMemoryTracking<Int64>> unbound_field_ids;
    if (name_mapping && !requested_columns->empty())
    {
        if (!schema_processor->hasClickHouseTableSchemaById(manifest_entry->resolved_schema_id))
            return {};
        unbound_field_ids = schema_processor->getFieldIdsUnboundByNameMapping(*name_mapping, manifest_entry->resolved_schema_id);
    }

    return Iceberg::getDataFileMinMaxCountStatistics(
        *manifest_entry, *schema_processor, *requested_columns, unbound_field_ids ? &*unbound_field_ids : nullptr);
}

IcebergDataObjectInfo::IcebergDataObjectInfo(const RelativePathWithMetadata & path_, const Iceberg::IcebergObjectSerializableInfo & info_)
    : ObjectInfo(path_)
    , info(info_)
{
}

std::shared_ptr<ISimpleTransform> IcebergDataObjectInfo::getPositionDeleteTransformer(
    ObjectStoragePtr object_storage,
    const Iceberg::IcebergPathResolver & path_resolver,
    const SharedHeader & header,
    const std::optional<FormatSettings> & format_settings,
    FormatParserSharedResourcesPtr parser_shared_resources,
    ContextPtr context_)
{
    IcebergDataObjectInfoPtr self = shared_from_this();
    if (usesStreamingPositionDeletes(context_))
    {
        /// Several spellings of the data file in one delete file give one ascending run of positions per spelling.
        auto streaming = std::make_shared<IcebergStreamingPositionDeleteTransform>(
            header, self, object_storage, path_resolver, format_settings, parser_shared_resources, context_);
        if (!streaming->hasUnorderedPositions())
            return streaming;
    }
    return std::make_shared<IcebergBitmapPositionDeleteTransform>(
        header, self, object_storage, path_resolver, format_settings, parser_shared_resources, context_);
}

bool IcebergDataObjectInfo::usesStreamingPositionDeletes(const ContextPtr & context_) const
{
    /// A deletion vector is already a bitmap, so there is nothing to stream.
    return !info.position_deletes_objects.empty() && !info.deletion_vector.has_value()
        && !context_->getSettingsRef()[Setting::use_roaring_bitmap_iceberg_positional_deletes].value;
}

namespace
{

void checkDataFileSupportsPositionDeletes(const Iceberg::IcebergObjectSerializableInfo & info)
{
    const String format = Poco::toUpper(info.file_format);
    if (format != "PARQUET" && format != "ORC" && format != "AVRO")
    {
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Position deletes are only supported for data files of Parquet, ORC and Avro formats in Iceberg, but got {}",
            info.file_format);
    }
}

}

void IcebergDataObjectInfo::addPositionDeleteFile(
    const Iceberg::ProcessedManifestFileEntryPtr & position_delete_file, const String & resolved_storage_path, bool this_file_only)
{
    chassert(!position_delete_file->parsed_entry->isDeletionVector());
    checkDataFileSupportsPositionDeletes(info);

    /// A deletion vector replaces all position delete files of the data file.
    if (info.deletion_vector.has_value())
        return;

    std::optional<String> reference_data_file_path;
    if (this_file_only)
        reference_data_file_path = info.data_object_file_path_key.serialize();
    info.position_deletes_objects.emplace_back(
        resolved_storage_path, position_delete_file->parsed_entry->file_format, std::move(reference_data_file_path),
        position_delete_file->sequence_number);
}

void IcebergDataObjectInfo::addDeletionVector(const Iceberg::ProcessedManifestFileEntryPtr & deletion_vector, const String & resolved_storage_path)
{
    chassert(deletion_vector->parsed_entry->isDeletionVector());
    checkDataFileSupportsPositionDeletes(info);

    const auto & entry = *deletion_vector->parsed_entry;
    if (!entry.referenced_data_file_path.has_value())
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg deletion vector does not have referenced_data_file");
    if (!entry.content_offset.has_value() || !entry.content_size_in_bytes.has_value())
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg deletion vector does not have content offset or size");
    if (info.deletion_vector.has_value())
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Multiple deletion vectors apply to the same Iceberg data file");

    /// There may be a mix of position delete files and deletion vectors (this happens if the table started as V2
    /// and then got updated to V3). Per the spec, apply only the deletion vector and disregard any position
    /// delete files.
    info.position_deletes_objects.clear();
    info.deletion_vector = Iceberg::DeletionVectorObject{resolved_storage_path, *entry.content_offset, *entry.content_size_in_bytes};
}

void IcebergDataObjectInfo::addEqualityDeleteObject(const Iceberg::ProcessedManifestFileEntryPtr & equality_delete_object, const String & resolved_storage_path)
{
    info.equality_deletes_objects.emplace_back(
        resolved_storage_path,
        equality_delete_object->parsed_entry->file_format,
        equality_delete_object->parsed_entry->equality_ids,
        equality_delete_object->resolved_schema_id);
}

#endif

void IcebergObjectSerializableInfo::serializeForClusterFunctionProtocol(WriteBuffer & out, size_t protocol_version) const
{
    checkVersion(protocol_version);
    writeStringBinary(data_object_file_path_key.serialize(), out);
    writeVarInt(underlying_format_read_schema_id, out);
    writeVarInt(schema_id_relevant_to_iterator, out);
    writeVarInt(sequence_number, out);
    writeStringBinary(file_format, out);
    {
        writeVarUInt(position_deletes_objects.size(), out);
        for (const auto & pos_delete_obj : position_deletes_objects)
        {
            writeStringBinary(pos_delete_obj.file_path, out);
            writeStringBinary(pos_delete_obj.file_format, out);
            if (pos_delete_obj.reference_data_file_path.has_value())
            {
                writeVarUInt(1, out);
                writeStringBinary(pos_delete_obj.reference_data_file_path.value(), out);
            }
            else
            {
                writeVarUInt(0, out);
            }
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_DELETION_VECTORS)
    {
        if (deletion_vector.has_value())
        {
            writeVarUInt(1, out);
            writeStringBinary(deletion_vector->file_path, out);
            writeVarInt(deletion_vector->content_offset, out);
            writeVarInt(deletion_vector->content_size_in_bytes, out);
        }
        else
        {
            writeVarUInt(0, out);
        }
    }
    else if (deletion_vector.has_value())
    {
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Iceberg deletion vector serialization is supported since protocol version {}, got: {}",
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_DELETION_VECTORS,
            protocol_version);
    }
    {
        writeVarUInt(equality_deletes_objects.size(), out);
        for (const auto & eq_delete_obj : equality_deletes_objects)
        {
            writeStringBinary(eq_delete_obj.file_path, out);
            writeStringBinary(eq_delete_obj.file_format, out);
            writeVarInt(eq_delete_obj.schema_id, out);
            if (eq_delete_obj.equality_ids.has_value())
            {
                writeVarUInt(1, out);
                writeVarUInt(eq_delete_obj.equality_ids->size(), out);
                for (const auto & equality_id : *eq_delete_obj.equality_ids)
                {
                    writeVarInt(equality_id, out);
                }
            }
            else
            {
                writeVarUInt(0, out);
            }
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_FILE_STATS)
    {
        if (record_count.has_value())
        {
            writeVarUInt(1, out);
            writeVarInt(*record_count, out);
        }
        else
        {
            writeVarUInt(0, out);
        }
        if (file_size_in_bytes.has_value())
        {
            writeVarUInt(1, out);
            writeVarInt(*file_size_in_bytes, out);
        }
        else
        {
            writeVarUInt(0, out);
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING)
    {
        if (first_row_id.has_value())
        {
            writeVarUInt(1, out);
            writeVarInt(*first_row_id, out);
        }
        else
        {
            writeVarUInt(0, out);
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_COLUMNS)
    {
        writeVarUInt(identity_partition_columns.size(), out);
        for (const auto & [name, value] : identity_partition_columns)
        {
            writeStringBinary(name, out);
            writeFieldBinary(value, out);
        }
    }
}

void IcebergObjectSerializableInfo::deserializeForClusterFunctionProtocol(ReadBuffer & in, size_t protocol_version)
{
    checkVersion(protocol_version);
    {
        String raw_path;
        readStringBinary(raw_path, in);
        data_object_file_path_key = IcebergPathFromMetadata::deserialize(std::move(raw_path));
    }
    readVarInt(underlying_format_read_schema_id, in);
    readVarInt(schema_id_relevant_to_iterator, in);
    readVarInt(sequence_number, in);
    readStringBinary(file_format, in);

    {
        size_t pos_delete_obj_size = 0;
        readVarUInt(pos_delete_obj_size, in);
        position_deletes_objects.resize(pos_delete_obj_size);
        for (size_t i = 0; i < pos_delete_obj_size; ++i)
        {
            Iceberg::PositionDeleteObject & pos_delete_obj = position_deletes_objects[i];
            readStringBinary(pos_delete_obj.file_path, in);
            readStringBinary(pos_delete_obj.file_format, in);
            size_t has_reference_path = 0;
            readVarUInt(has_reference_path, in);
            if (has_reference_path)
            {
                String reference_path;
                readStringBinary(reference_path, in);
                pos_delete_obj.reference_data_file_path = reference_path;
            }
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_DELETION_VECTORS)
    {
        size_t has_deletion_vector = 0;
        readVarUInt(has_deletion_vector, in);
        if (has_deletion_vector)
        {
            Iceberg::DeletionVectorObject value;
            readStringBinary(value.file_path, in);
            readVarInt(value.content_offset, in);
            readVarInt(value.content_size_in_bytes, in);
            deletion_vector = std::move(value);
        }
        else
        {
            deletion_vector = std::nullopt;
        }
    }
    {
        size_t eq_delete_obj_size = 0;
        readVarUInt(eq_delete_obj_size, in);
        equality_deletes_objects.resize(eq_delete_obj_size);
        for (size_t i = 0; i < eq_delete_obj_size; ++i)
        {
            Iceberg::EqualityDeleteObject & eq_delete_obj = equality_deletes_objects[i];
            readStringBinary(eq_delete_obj.file_path, in);
            readStringBinary(eq_delete_obj.file_format, in);
            readVarInt(eq_delete_obj.schema_id, in);
            size_t has_equality_ids = 0;
            readVarUInt(has_equality_ids, in);
            if (has_equality_ids)
            {
                size_t equality_ids_size = 0;
                readVarUInt(equality_ids_size, in);
                eq_delete_obj.equality_ids = std::vector<Int32>{};
                for (size_t j = 0; j < equality_ids_size; ++j)
                {
                    Int32 equality_id = 0;
                    readVarInt(equality_id, in);
                    eq_delete_obj.equality_ids->push_back(equality_id);
                }
            }
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_FILE_STATS)
    {
        size_t has_record_count = 0;
        readVarUInt(has_record_count, in);
        if (has_record_count)
        {
            Int64 value = 0;
            readVarInt(value, in);
            record_count = value;
        }
        else
        {
            record_count = std::nullopt;
        }
        size_t has_file_size = 0;
        readVarUInt(has_file_size, in);
        if (has_file_size)
        {
            Int64 value = 0;
            readVarInt(value, in);
            file_size_in_bytes = value;
        }
        else
        {
            file_size_in_bytes = std::nullopt;
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING)
    {
        size_t has_first_row_id = 0;
        readVarUInt(has_first_row_id, in);
        if (has_first_row_id)
        {
            Int64 value = 0;
            readVarInt(value, in);
            first_row_id = value;
        }
        else
        {
            first_row_id = std::nullopt;
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_COLUMNS)
    {
        size_t identity_partition_columns_size = 0;
        readVarUInt(identity_partition_columns_size, in);
        identity_partition_columns.clear();
        identity_partition_columns.reserve(identity_partition_columns_size);
        for (size_t i = 0; i < identity_partition_columns_size; ++i)
        {
            String name;
            readStringBinary(name, in);
            identity_partition_columns.emplace_back(std::move(name), readFieldBinary(in));
        }
    }
}

void IcebergObjectSerializableInfo::checkVersion(size_t protocol_version) const
{
    if (protocol_version < DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_METADATA)
    {
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "IcebergObjectSerializableInfo serialization is supported since protocol version {}, got: {}",
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_METADATA,
            protocol_version);
    }
}
}
