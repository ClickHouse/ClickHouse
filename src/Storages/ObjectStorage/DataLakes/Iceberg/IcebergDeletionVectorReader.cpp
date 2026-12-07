#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDeletionVectorReader.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/Puffin/PuffinBlockInputFormat.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Common/Exception.h>
#include <Common/maskSensitiveQueryParameters.h>

#include <roaring/roaring64map.hh>

#include <limits>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int INCORRECT_DATA;
}

namespace DB::Iceberg
{

std::unique_ptr<roaring::Roaring64Map> readIcebergDeletionVector(
    const String & file_path,
    Int64 content_offset,
    Int64 content_size_in_bytes,
    const ObjectStoragePtr & object_storage,
    ContextPtr context,
    LoggerPtr log)
{
    if (content_offset < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg deletion vector content offset cannot be negative: {}", content_offset);
    if (content_size_in_bytes < 12)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Iceberg deletion vector blob is too small: {}", content_size_in_bytes);
    if (content_size_in_bytes > std::numeric_limits<Int64>::max() - content_offset)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg deletion vector content range overflows: offset {}, size {}", content_offset, content_size_in_bytes);

    RelativePathWithMetadata object_info(file_path);
    /// The blob is a small range inside a Puffin file shared by many data files. Read only that
    /// range, and skip the whole-file prefetch: it starts at byte 0 and the seek below would
    /// block on it before discarding it.
    auto read_settings = context->getReadSettings();
    read_settings.remote_fs_settings.prefetch = false;
    auto read_buffer = createReadBuffer(object_info, object_storage, context, log, read_settings);
    read_buffer->seek(content_offset, SEEK_SET);
    read_buffer->setReadUntilPosition(static_cast<size_t>(content_offset + content_size_in_bytes));

    String blob(static_cast<size_t>(content_size_in_bytes), '\0');
    read_buffer->readStrict(blob.data(), blob.size());

    /// The envelope and bitmap decoding are shared with the Puffin input format.
    auto bitmap = std::make_unique<roaring::Roaring64Map>();
    forEachDeletionVectorPosition(blob, [&](UInt64 position) { bitmap->add(position); });
    return bitmap;
}

std::shared_ptr<const PuffinBlobDescriptors> readPuffinBlobDescriptors(
    const String & file_path, const ObjectStoragePtr & object_storage, ContextPtr context, LoggerPtr log)
{
    RelativePathWithMetadata object_info(file_path);
    auto read_settings = context->getReadSettings();
    read_settings.remote_fs_settings.random_access = true;
    auto read_buffer = createReadBuffer(object_info, object_storage, context, log, read_settings);
    /// The Puffin spec does not bound the footer, and Iceberg writers put all vectors of one write into one file.
    auto footer = readPuffinFooter(*read_buffer, /*seekable_read=*/ true, /*limit_footer_size=*/ false);

    auto descriptors = std::make_shared<PuffinBlobDescriptors>();
    for (auto & blob : footer.blobs)
    {
        PuffinBlobDescriptors::Blob descriptor;
        descriptor.type = std::move(blob.type);
        if (descriptor.type == PUFFIN_DELETION_VECTOR_BLOB_TYPE)
            descriptor.referenced_data_file = blob.properties.at("referenced-data-file");
        if (!descriptors->blobs.emplace(std::pair{blob.offset, blob.length}, std::move(descriptor)).second)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Puffin file '{}' describes two blobs at offset {} and size {}",
                file_path,
                blob.offset,
                blob.length);
    }
    return descriptors;
}

void checkIcebergDeletionVectorBlob(
    const PuffinBlobDescriptors & descriptors,
    Int64 content_offset,
    Int64 content_size_in_bytes,
    const IcebergPathFromMetadata & data_file,
    const IcebergPathFromMetadata & puffin_file,
    const IcebergPathResolver & path_resolver)
{
    auto it = descriptors.blobs.find({content_offset, content_size_in_bytes});
    if (it == descriptors.blobs.end() || it->second.type != PUFFIN_DELETION_VECTOR_BLOB_TYPE)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg deletion vector of data file '{}' points at offset {} and size {} of Puffin file '{}', "
            "which is not a deletion vector blob in its footer",
            data_file,
            content_offset,
            content_size_in_bytes,
            puffin_file);

    const String & referenced_data_file = it->second.referenced_data_file;
    if (referenced_data_file == data_file.serialize())
        return;

    /// The footer may spell the path of the data file differently, like `file:/x` for `file:///x`, as the manifest entry
    /// of the vector may in its `referenced_data_file`: paths that resolve to one file of the storage name the same
    /// data file, see `IcebergPathResolver::matchPositionDeleteBounds`.
    const auto data_file_identity = path_resolver.tryStorageIdentity(data_file);
    if (data_file_identity
        && path_resolver.tryStorageIdentity(IcebergPathFromMetadata::deserialize(referenced_data_file)) == data_file_identity)
        return;

    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "Iceberg deletion vector of data file '{}' points at the blob at offset {} of Puffin file '{}', "
        "whose `referenced-data-file` is '{}'",
        data_file,
        content_offset,
        puffin_file,
        maskCredentialsInURI(referenced_data_file));
}

}
