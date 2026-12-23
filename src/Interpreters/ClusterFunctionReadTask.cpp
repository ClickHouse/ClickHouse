#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/SetSerialization.h>
#include <Interpreters/Context.h>
#include <AggregateFunctions/AggregateFunctionGroupBitmapData.h>
#include <Core/Settings.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceDataObjectInfo.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Formats/FormatFactory.h>
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#include "config.h"

namespace DB
{
namespace ErrorCodes
{
    extern const int UNKNOWN_PROTOCOL;
    extern const int LOGICAL_ERROR;
}
namespace Setting
{
    extern const SettingsBool cluster_function_process_archive_on_multiple_nodes;
}

ClusterFunctionReadTaskResponse::ClusterFunctionReadTaskResponse(ObjectInfoPtr object, const ContextPtr & context)
{
    if (!object)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "`object` cannot be null");

    if (object->data_lake_metadata.has_value())
    {
        data_lake_metadata = object->data_lake_metadata.value();
        /// These fields are not sent to replicas, so the objects that have them must be read locally.
        if (data_lake_metadata.selected_rows || data_lake_metadata.additional_file_columns)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Object {} has selected rows or additional file columns, which cannot be sent to a replica",
                object->getPath());
    }

#if USE_AVRO
    if (std::dynamic_pointer_cast<IcebergDataObjectInfo>(object))
    {
        iceberg_info = dynamic_cast<IcebergDataObjectInfo &>(*object).info;
    }
#endif
    if (!iceberg_info.has_value())
        file_size_hint = object->getFileSizeHint();

#if USE_LANCE
    if (const auto * lance_object = typeid_cast<const LanceDatasetObjectInfo *>(object.get()))
        lance_info = lance_object->toSerializableInfo();
#endif

    const bool send_over_whole_archive = !context->getSettingsRef()[Setting::cluster_function_process_archive_on_multiple_nodes];
    path = send_over_whole_archive ? object->getPathOrPathToArchiveIfArchive() : object->getPath();
    if (!send_over_whole_archive)
        archive_entry_index = object->archive_entry_index;
    read_source_index = object->relative_path_with_metadata.read_source_index;
    file_bucket_info = object->file_bucket_info;
}

ClusterFunctionReadTaskResponse::ClusterFunctionReadTaskResponse(const std::string & path_)
    : path(path_)
{
}

ObjectInfoPtr ClusterFunctionReadTaskResponse::getObjectInfo() const
{
    if (isEmpty())
        return {};

    ObjectInfoPtr object;

    if (iceberg_info.has_value())
    {
#if USE_AVRO
        auto iceberg_object = std::make_shared<IcebergDataObjectInfo>(RelativePathWithMetadata{path});
        iceberg_object->info = iceberg_info.value();
        object = iceberg_object;
#else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg support is disabled");
#endif
    }
#if USE_LANCE
    else if (lance_info.has_value())
    {
        object = std::make_shared<LanceDatasetObjectInfo>(RelativePathWithMetadata{path}, *lance_info);
    }
#endif
    else if (file_size_hint)
    {
        object = std::make_shared<ObjectInfoWithFileSizeHint>(RelativePathWithMetadata{path}, *file_size_hint);
    }
    else
    {
        object = std::make_shared<ObjectInfo>(path);
    }
    object->relative_path_with_metadata.read_source_index = read_source_index;
    object->archive_entry_index = archive_entry_index;
    object->data_lake_metadata = data_lake_metadata;
    object->file_bucket_info = file_bucket_info;

    return object;
}

void ClusterFunctionReadTaskResponse::serialize(WriteBuffer & out, size_t worker_protocol_version) const
{
    auto protocol_version
        = std::min(static_cast<UInt64>(worker_protocol_version), static_cast<UInt64>(DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION));

    /// An older worker keeps the row count and the query condition cache per file, so it must not read a part of one.
    if (file_bucket_info && protocol_version < DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE)
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Worker protocol version {} cannot read a part of a file (minimum protocol version: {}). "
            "Set `cluster_table_function_split_granularity = 'file'` until all servers of the cluster are upgraded",
            protocol_version,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE);

    writeVarUInt(protocol_version, out);
    writeStringBinary(path, out);

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_METADATA)
    {
        SerializedSetsRegistry registry;
        if (data_lake_metadata.schema_transform)
            data_lake_metadata.schema_transform->serialize(out, ActionsDAGSerializationVersion(0), registry);
        else
            ActionsDAG().serialize(out, ActionsDAGSerializationVersion(0), registry);

        if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_EXCLUDED_ROWS)
        {
            if (data_lake_metadata.excluded_rows)
                data_lake_metadata.excluded_rows->write(out);
            else
                DataLakeObjectMetadata::ExcludedRows().write(out);
        }
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO)
    {
        if (file_bucket_info)
        {
            /// Write format name so we can create appropriate file bucket info during deserialization.
            writeStringBinary(file_bucket_info->getFormatName(), out);
            file_bucket_info->serialize(out, protocol_version);
        }
        else
        {
            /// Write empty string as format name if file_bucket_info is not set.
            writeStringBinary("", out);
        }
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_METADATA)
    {
        if (iceberg_info.has_value())
        {
            writeVarUInt(1, out);
            iceberg_info->serializeForClusterFunctionProtocol(out, protocol_version);
        }
        else
        {
            writeVarUInt(0, out);
        }
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_READ_SOURCE_INDEX)
    {
        writeVarUInt(read_source_index.has_value(), out);
        if (read_source_index)
            writeVarUInt(*read_source_index, out);
    }
    else if (read_source_index.has_value())
    {
        /// Fail closed: downgrading the task to a path-only `ObjectInfo` would make the worker treat all
        /// web URL shards as failover for that path, reading only the first available source and silently
        /// missing rows from the other shards. A worker that cannot carry `read_source_index` must not run
        /// such a task.
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Worker protocol version {} cannot carry `read_source_index`, which is required for distributed "
            "reads of wildcard URL shards (minimum protocol version: {})",
            protocol_version,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_READ_SOURCE_INDEX);
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ARCHIVE_ENTRY_INDEX)
    {
        writeVarUInt(archive_entry_index.has_value(), out);
        if (archive_entry_index)
            writeVarUInt(*archive_entry_index, out);
    }
    else if (archive_entry_index.has_value())
    {
        /// Fail closed: without the position the worker would read the first entry with this name.
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Worker protocol version {} cannot carry `archive_entry_index`, which is required to read an archive entry "
            "whose name an earlier entry of the archive has (minimum protocol version: {})",
            protocol_version,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ARCHIVE_ENTRY_INDEX);
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_NUM_ROWS)
    {
        writeVarUInt(data_lake_metadata.num_rows.has_value(), out);
        if (data_lake_metadata.num_rows)
            writeVarUInt(*data_lake_metadata.num_rows, out);
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_FILE_SIZE)
    {
        writeVarUInt(file_size_hint.has_value(), out);
        if (file_size_hint)
            writeVarUInt(*file_size_hint, out);
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_LANCE_METADATA)
    {
#if USE_LANCE
        if (lance_info.has_value())
        {
            writeVarUInt(1, out);
            lance_info->serializeForClusterFunctionProtocol(out, protocol_version);
        }
        else
#endif
        {
            writeVarUInt(0, out);
        }
    }
#if USE_LANCE
    else if (lance_info.has_value())
    {
        /// Fail closed: path-only ObjectInfo cannot drive Lance fragment packs.
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Worker protocol version {} cannot carry Lance fragment-pack metadata "
            "(minimum protocol version: {})",
            protocol_version,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_LANCE_METADATA);
    }
#endif
}

void ClusterFunctionReadTaskResponse::deserialize(ReadBuffer & in, const ContextPtr & context)
{
    size_t protocol_version = 0;
    readVarUInt(protocol_version, in);
    if (protocol_version < DBMS_CLUSTER_INITIAL_PROCESSING_PROTOCOL_VERSION || protocol_version > DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION)
    {
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Supported protocol versions are in range [{}, {}], got: {}",
            DBMS_CLUSTER_INITIAL_PROCESSING_PROTOCOL_VERSION,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION,
            protocol_version);
    }

    readStringBinary(path, in);
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_METADATA)
    {
        DeserializedSetsRegistry registry;
        auto transform = std::make_shared<ActionsDAG>(
            ActionsDAG::deserialize(in, ActionsDAGSerializationVersion(0), registry, context, getBinaryTypeDecodingComplexityLimit(context)));

        if (!path.empty() && !transform->getInputs().empty())
        {
            data_lake_metadata.schema_transform = std::move(transform);
        }
        if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_EXCLUDED_ROWS)
        {
            data_lake_metadata.excluded_rows = std::make_shared<DataLakeObjectMetadata::ExcludedRows>();
            data_lake_metadata.excluded_rows->read(in);
        }
    }

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO)
    {
        String format;
        readStringBinary(format, in);
        if (!format.empty())
        {
            file_bucket_info = FormatFactory::instance().getFileBucketInfo(format);
            file_bucket_info->deserialize(in, protocol_version);
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_METADATA)
    {
        auto has_iceberg_metadata = false;
        readVarUInt(has_iceberg_metadata, in);
        if (has_iceberg_metadata)
        {
            iceberg_info = Iceberg::IcebergObjectSerializableInfo{};
            iceberg_info->deserializeForClusterFunctionProtocol(in, protocol_version);
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_READ_SOURCE_INDEX)
    {
        bool has_read_source_index = false;
        readVarUInt(has_read_source_index, in);
        if (has_read_source_index)
        {
            UInt64 value = 0;
            readVarUInt(value, in);
            read_source_index = value;
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ARCHIVE_ENTRY_INDEX)
    {
        bool has_archive_entry_index = false;
        readVarUInt(has_archive_entry_index, in);
        if (has_archive_entry_index)
        {
            UInt64 value = 0;
            readVarUInt(value, in);
            archive_entry_index = value;
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_NUM_ROWS)
    {
        bool has_num_rows = false;
        readVarUInt(has_num_rows, in);
        if (has_num_rows)
        {
            UInt64 value = 0;
            readVarUInt(value, in);
            data_lake_metadata.num_rows = value;
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_DATA_LAKE_FILE_SIZE)
    {
        bool has_file_size_hint = false;
        readVarUInt(has_file_size_hint, in);
        if (has_file_size_hint)
        {
            UInt64 value = 0;
            readVarUInt(value, in);
            file_size_hint = value;
        }
    }
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_LANCE_METADATA)
    {
        bool has_lance_metadata = false;
        readVarUInt(has_lance_metadata, in);
        if (has_lance_metadata)
        {
#if USE_LANCE
            lance_info = Lance::LanceObjectSerializableInfo{};
            lance_info->deserializeForClusterFunctionProtocol(in, protocol_version);
#else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Lance support is disabled");
#endif
        }
    }
}

}
