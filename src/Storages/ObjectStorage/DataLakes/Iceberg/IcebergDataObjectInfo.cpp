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
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
#include <Common/Exception.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <algorithm>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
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
    const String & metadata_path_,
    Int32 schema_id_relevant_to_iterator_,
    std::vector<Iceberg::IdentityPartitionColumn> identity_partition_columns_,
    ObjectStoragePtr resolved_storage_,
    const String & resolved_key_)
    : ObjectInfo(RelativePathWithMetadata(resolved_key_.empty() ? metadata_path_ : resolved_key_))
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
    , resolved_storage(std::move(resolved_storage_))
{
    chassert(resolved_key_.empty() == (resolved_storage == nullptr));
    if (data_manifest_file_entry_->parsed_entry->split_offsets.has_value())
        for (Int64 offset : *data_manifest_file_entry_->parsed_entry->split_offsets)
            if (offset >= 0)
                split_offsets.push_back(static_cast<UInt64>(offset));
}

IcebergDataObjectInfo::IcebergDataObjectInfo(const RelativePathWithMetadata & path_)
    : ObjectInfo(path_)
{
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
    ContextPtr context_,
    std::shared_ptr<ExternalStorageCache> external_storages)
{
    IcebergDataObjectInfoPtr self = shared_from_this();
    if (usesStreamingPositionDeletes(context_))
    {
        /// Several spellings of the data file in one delete file give one ascending run of positions per spelling.
        auto streaming = std::make_shared<IcebergStreamingPositionDeleteTransform>(
            header, self, object_storage, path_resolver, format_settings, parser_shared_resources, context_, external_storages);
        if (!streaming->hasUnorderedPositions())
            return streaming;
    }
    return std::make_shared<IcebergBitmapPositionDeleteTransform>(
        header, self, object_storage, path_resolver, format_settings, parser_shared_resources, context_, external_storages);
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
        position_delete_file->sequence_number, position_delete_file->parsed_entry->file_size_in_bytes);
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

std::pair<ObjectStoragePtr, String> IcebergDataObjectInfo::resolveDeleteFileStorage(
    const String & table_location,
    const String & file_path,
    const ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver) const
{
    if (auto it = info.delete_file_keys_in_base_storage.find(file_path); it != info.delete_file_keys_in_base_storage.end())
        return {base_storage, it->second};
    return resolveObjectStorageForPath(table_location, file_path, base_storage, external_storages, context, path_resolver);
}

#endif

void IcebergObjectSerializableInfo::serializeForClusterFunctionProtocol(WriteBuffer & out, size_t protocol_version) const
{
    checkVersion(protocol_version);

    /// Older workers open a delete path as a key in the base storage without resolving it.
    auto delete_path_for_protocol = [&](const String & path) -> String
    {
        if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_ABSOLUTE_PATH)
            return path;
        auto it = delete_file_keys_in_base_storage.find(path);
        if (it == delete_file_keys_in_base_storage.end())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Iceberg delete file '{}' has no resolved key for cluster processing protocol version {}",
                path,
                protocol_version);
        return it->second;
    };

    writeStringBinary(data_object_file_path_key.serialize(), out);
    writeVarInt(underlying_format_read_schema_id, out);
    writeVarInt(schema_id_relevant_to_iterator, out);
    writeVarInt(sequence_number, out);
    writeStringBinary(file_format, out);
    {
        writeVarUInt(position_deletes_objects.size(), out);
        for (const auto & pos_delete_obj : position_deletes_objects)
        {
            writeStringBinary(delete_path_for_protocol(pos_delete_obj.file_path), out);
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
            writeStringBinary(delete_path_for_protocol(deletion_vector->file_path), out);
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
            writeStringBinary(delete_path_for_protocol(eq_delete_obj.file_path), out);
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
        const bool sites_are_sent = protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_PATHS;

        /// The older layout implies a whole-column site named after the field, so it carries only such columns.
        std::vector<const IdentityPartitionColumn *> sent_columns;
        sent_columns.reserve(identity_partition_columns.size());
        for (const auto & column : identity_partition_columns)
        {
            const bool joined_name_is_a_site = std::ranges::any_of(
                column.injection_sites, [&](const auto & site) { return site.second.empty() && site.first == column.name; });
            if (sites_are_sent || joined_name_is_a_site)
                sent_columns.push_back(&column);
        }

        writeVarUInt(sent_columns.size(), out);
        for (const auto * column : sent_columns)
        {
            writeStringBinary(column->name, out);
            writeFieldBinary(column->value, out);
        }

        if (sites_are_sent)
        {
            for (const auto * column : sent_columns)
            {
                writeVarUInt(column->injection_sites.size(), out);
                for (const auto & [header_name, remaining] : column->injection_sites)
                {
                    writeStringBinary(header_name, out);
                    writeVarUInt(remaining.size(), out);
                    for (const auto & segment : remaining)
                        writeStringBinary(segment, out);
                }
            }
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

    /// Every count below comes from the peer, so the containers grow with the data read, not with the counts.
    {
        size_t pos_delete_obj_size = 0;
        readVarUInt(pos_delete_obj_size, in);
        position_deletes_objects.clear();
        for (size_t i = 0; i < pos_delete_obj_size; ++i)
        {
            Iceberg::PositionDeleteObject & pos_delete_obj = position_deletes_objects.emplace_back();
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
        equality_deletes_objects.clear();
        for (size_t i = 0; i < eq_delete_obj_size; ++i)
        {
            Iceberg::EqualityDeleteObject & eq_delete_obj = equality_deletes_objects.emplace_back();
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
        for (size_t i = 0; i < identity_partition_columns_size; ++i)
        {
            String name;
            readStringBinary(name, in);
            Field value = readFieldBinary(in);
            /// An older peer sends no sites: the name alone is the whole-column site.
            identity_partition_columns.push_back(
                Iceberg::IdentityPartitionColumn{name, {{name, Names{}}}, std::move(value)});
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_IDENTITY_PARTITION_PATHS)
    {
        for (auto & column : identity_partition_columns)
        {
            size_t sites_size = 0;
            readVarUInt(sites_size, in);
            column.injection_sites.clear();
            for (size_t i = 0; i < sites_size; ++i)
            {
                String header_name;
                readStringBinary(header_name, in);
                size_t remaining_size = 0;
                readVarUInt(remaining_size, in);
                Names remaining;
                for (size_t j = 0; j < remaining_size; ++j)
                    readStringBinary(remaining.emplace_back(), in);
                column.injection_sites.emplace_back(std::move(header_name), std::move(remaining));
            }
        }
    }

    /// Older initiators send delete files as keys in the base storage.
    if (protocol_version < DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_ABSOLUTE_PATH)
    {
        delete_file_keys_in_base_storage.clear();
        for (const auto & pos_delete_obj : position_deletes_objects)
            delete_file_keys_in_base_storage.emplace(pos_delete_obj.file_path, pos_delete_obj.file_path);
        if (deletion_vector.has_value())
            delete_file_keys_in_base_storage.emplace(deletion_vector->file_path, deletion_vector->file_path);
        for (const auto & eq_delete_obj : equality_deletes_objects)
            delete_file_keys_in_base_storage.emplace(eq_delete_obj.file_path, eq_delete_obj.file_path);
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
