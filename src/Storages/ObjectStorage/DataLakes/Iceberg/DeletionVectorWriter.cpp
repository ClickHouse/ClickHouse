#include <Storages/ObjectStorage/DataLakes/Iceberg/DeletionVectorWriter.h>

#if USE_AVRO

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Processors/Formats/Impl/Puffin/PuffinDeletionVector.h>
#include <Processors/Formats/Impl/Puffin/PuffinWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <DataFile.hh>
#include <Generic.hh>
#include <GenericDatum.hh>

#include <Poco/String.h>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

namespace
{

Int64 getWrittenSize(WriteBuffer & buf, const IcebergPathFromMetadata & path, const IcebergPathResolver & path_resolver, const ObjectStoragePtr & object_storage)
{
    auto size = static_cast<Int64>(buf.count());
    if (size == 0)
        size = static_cast<Int64>(object_storage->getObjectMetadata(path_resolver.resolve(path), /*with_tags=*/ false).size_bytes);
    return size;
}

Int64 writeNewObject(
    const IcebergPathFromMetadata & path,
    const IcebergPathResolver & path_resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    const std::function<void(WriteBuffer &)> & write)
{
    const auto storage_path = path_resolver.resolve(path);
    auto buf = object_storage->writeObject(
        StoredObject(storage_path), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, context->getWriteSettings());
    try
    {
        write(*buf);
        buf->finalize();
        return getWrittenSize(*buf, path, path_resolver, object_storage);
    }
    catch (...)
    {
        buf->cancel();
        try
        {
            object_storage->removeObjectIfExists(StoredObject(storage_path));
        }
        catch (...)
        {
            tryLogCurrentException("IcebergDeletionVectorWriter", "Cannot remove a file of a failed write");
        }
        throw;
    }
}

}

WrittenDeletionVectorsFile writeDeletionVectorsFile(
    std::map<String, roaring::Roaring64Map> & positions_by_data_file,
    FileNamesGenerator & filename_generator,
    const IcebergPathResolver & path_resolver,
    ObjectStoragePtr object_storage,
    ContextPtr context)
{
    WrittenDeletionVectorsFile result;
    result.path = filename_generator.generateDeletionVectorFile();
    result.size_in_bytes = writeNewObject(result.path, path_resolver, object_storage, context, [&](WriteBuffer & buf)
    {
        PuffinWriter puffin(buf);
        for (auto & [data_file, positions] : positions_by_data_file)
        {
            const String bytes = serializeDeletionVectorBlob(positions);
            const UInt64 cardinality = positions.cardinality();
            const auto blob = puffin.addBlob(makeDeletionVectorBlobMetadata(data_file, cardinality), bytes);
            result.vectors.emplace(
                data_file,
                WrittenDeletionVector{
                    .location = DeletionVectorLocation{
                        .referenced_data_file = IcebergPathFromMetadata::deserialize(data_file),
                        .content_offset = blob.offset,
                        .content_size_in_bytes = blob.length},
                    .cardinality = cardinality});
        }
        puffin.finalize();
    });
    return result;
}

RewrittenDeleteManifest rewriteDeleteManifest(
    const ManifestFileCacheKey & source,
    const std::unordered_set<String> & data_files_with_replaced_vectors,
    const std::unordered_set<String> & replaced_position_delete_files,
    const Poco::JSON::Object::Ptr & metadata,
    const Poco::JSON::Object::Ptr & new_snapshot,
    FileNamesGenerator & filename_generator,
    const IcebergPathResolver & path_resolver,
    ObjectStoragePtr object_storage,
    ContextPtr context)
{
    if (source.content_type != ManifestFileContentType::DELETE)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Manifest {} holds a replaced delete file, but it is not a delete manifest",
            source.manifest_file_path.serialize());

    Manifest manifest(
        filename_generator.generateManifestEntryName(),
        FileContentType::POSITION_DELETE,
        ManifestPartitioning{
            .spec_id = source.partition_spec_id, .spec = getPartitionSpecById(metadata, source.partition_spec_id), .columns = {}, .types = {}},
        /* format */ "",
        /* sample_block */ nullptr,
        /* with_partition_summary */ false);
    auto source_manifest = std::make_shared<const SourceManifest>(source, object_storage, path_resolver, context);
    manifest.setRewriteSource(source_manifest);
    const Int64 deleting_snapshot_id = new_snapshot->getValue<Int64>(f_metadata_snapshot_id);
    for (const auto & entry : source_manifest->getEntries())
    {
        const auto data_file = source_manifest->getDataFile(entry);
        bool replaced = false;
        if (data_file.get<Int32>(f_content) == static_cast<Int32>(FileContentType::POSITION_DELETE))
        {
            if (Poco::toLower(data_file.get<String>(f_file_format)) != "puffin")
                replaced = replaced_position_delete_files.contains(entry.file_path);
            else if (const auto referenced_data_file = data_file.getOptional<String>(f_referenced_data_file))
                replaced = data_files_with_replaced_vectors.contains(*referenced_data_file);
        }

        if (replaced)
            manifest.addDeletedEntry(entry, deleting_snapshot_id);
        else
            manifest.addExistingEntry(entry);
    }
    manifest.writeToObjectStorage(object_storage, path_resolver, metadata, new_snapshot, context->getWriteSettings());

    return RewrittenDeleteManifest{
        .manifest_list_entry = ManifestListEntry(manifest),
        .removed_files = manifest.getDeletedFilesCount(),
        .removed_rows = manifest.getDeletedRowsCount()};
}

/// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)

}

#endif
