#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskFromAST.h>
#include <Disks/DiskObjectStorage/MetadataStorages/InMemoryRemovalQueue.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDiskTransactionOperations.h>
#include <Disks/DiskObjectStorage/MetadataStorages/NormalizedPath.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PersistentRemovalQueue.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

#include <IO/ReadHelpers.h>

#include <filesystem>
#include <memory>
#include <shared_mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int FILE_DOESNT_EXIST;
}

namespace
{

bool isRoot(const std::string & path)
{
    return normalizePath(path).empty();
}

RemovalQueuePtr createRemovalQueue(const DiskPtr & disk, const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    /// A query-local disk does not take the queue that is persisted next to the metadata: the disk only reads,
    /// and its removal thread would remove the blobs of that queue from the object storage.
    if (DiskFromAST::isCreatingTransientDisk() || !config.getBool(config_prefix + ".persistent_removal_log", true))
        return std::make_unique<InMemoryRemovalQueue>();

    return std::make_unique<PersistentRemovalQueue>(
        disk,
        std::string(MetadataStorageFromDisk::SYSTEM_METADATA_DIR),
        config.getUInt64(config_prefix + ".metadata_removal_log_compaction_threshold", 1000));
}

class DirectoryIteratorSkippingSystemMetadata final : public IDirectoryIterator
{
public:
    explicit DirectoryIteratorSkippingSystemMetadata(DirectoryIteratorPtr impl_)
        : impl(std::move(impl_))
    {
        skipSystemMetadata();
    }

    void next() override
    {
        impl->next();
        skipSystemMetadata();
    }

    [[nodiscard]] bool isValid() const override { return impl->isValid(); }
    [[nodiscard]] std::string path() const override { return impl->path(); }
    [[nodiscard]] std::string name() const override { return impl->name(); }

private:
    void skipSystemMetadata()
    {
        while (impl->isValid() && impl->name() == MetadataStorageFromDisk::SYSTEM_METADATA_DIR)
            impl->next();
    }

    const DirectoryIteratorPtr impl;
};

}

MetadataStorageFromDisk::MetadataStorageFromDisk(
    DiskPtr disk_,
    std::string compatible_key_prefix_,
    ObjectStorageKeyGeneratorPtr key_generator_,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix)
    : disk(disk_)
    , compatible_key_prefix(std::move(compatible_key_prefix_))
    , key_generator(std::move(key_generator_))
    , objects_to_remove(createRemovalQueue(disk_, config, config_prefix))
{
}

const std::string & MetadataStorageFromDisk::getPath() const
{
    return disk->getPath();
}

void MetadataStorageFromDisk::syncMetadataFile(const std::string & path)
{
    /// The shared lock spans the existence check and the open: WriteMode::Append opens with O_CREAT,
    /// so without it a concurrent commit could unlink the path in between and we would fsync a
    /// freshly created zero-length metadata record over a valid mapping. Shared is the right
    /// strength - nothing here mutates metadata, and only the unique_lock commit removes files.
    std::shared_lock lock(metadata_mutex);

    /// Absence here means the caller ran before the metadata was recorded, which no caller is
    /// allowed to do: a silent skip would make the sync invisibly dead.
    if (!disk->existsFile(path))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Can't fsync metadata file {}, it does not exist", path);

    /// WriteMode::Append neither truncates the file nor writes to it, so the buffer only serves to
    /// carry the descriptor its sync fdatasyncs. Nothing is ever buffered, hence the 1-byte size.
    auto buf = disk->writeFile(path, 1, WriteMode::Append);
    buf->sync();
    buf->finalize();
}

bool MetadataStorageFromDisk::existsFile(const std::string & path) const
{
    return disk->existsFile(path);
}

bool MetadataStorageFromDisk::existsDirectory(const std::string & path) const
{
    return disk->existsDirectory(path);
}

bool MetadataStorageFromDisk::existsFileOrDirectory(const std::string & path) const
{
    return disk->existsFileOrDirectory(path);
}

Poco::Timestamp MetadataStorageFromDisk::getLastModified(const std::string & path) const
{
    return disk->getLastModified(path);
}

time_t MetadataStorageFromDisk::getLastChanged(const std::string & path) const
{
    return disk->getLastChanged(path);
}

uint64_t MetadataStorageFromDisk::getFileSize(const String & path) const
{
    return getTotalSize(readMetadata(path)->objects);
}

std::vector<std::string> MetadataStorageFromDisk::listDirectory(const std::string & path) const
{
    std::vector<std::string> result_files;
    disk->listFiles(path, result_files);
    if (isRoot(path))
        std::erase(result_files, MetadataStorageFromDisk::SYSTEM_METADATA_DIR);
    return result_files;
}

DirectoryIteratorPtr MetadataStorageFromDisk::iterateDirectory(const std::string & path) const
{
    auto it = disk->iterateDirectory(path);
    if (isRoot(path))
        return std::make_unique<DirectoryIteratorSkippingSystemMetadata>(std::move(it));
    return it;
}

std::string MetadataStorageFromDisk::readFileToString(const std::string & path) const
{
    auto buf = disk->readFile(path, ReadSettings{});
    std::string result;
    readStringUntilEOF(result, *buf);
    return result;
}

std::string MetadataStorageFromDisk::readInlineDataToString(const std::string & path) const
{
    return readMetadata(path)->inline_data;
}

DiskObjectStorageMetadataPtr MetadataStorageFromDisk::readMetadataUnlocked(const std::string & path, std::shared_lock<SharedMutex> &) const
{
    auto metadata = std::make_unique<DiskObjectStorageMetadata>(compatible_key_prefix, path);
    auto str = readFileToString(path);
    metadata->deserializeFromString(str);
    return metadata;
}

DiskObjectStorageMetadataPtr MetadataStorageFromDisk::readMetadataUnlocked(const std::string & path, std::unique_lock<SharedMutex> &) const
{
    auto metadata = std::make_unique<DiskObjectStorageMetadata>(compatible_key_prefix, path);
    auto str = readFileToString(path);
    metadata->deserializeFromString(str);
    return metadata;
}

DiskObjectStorageMetadataPtr MetadataStorageFromDisk::readMetadata(const std::string & path) const
{
    std::shared_lock lock(metadata_mutex);
    return readMetadataUnlocked(path, lock);
}

std::unordered_map<String, String> MetadataStorageFromDisk::getSerializedMetadata(const std::vector<String> & file_paths) const
{
    std::shared_lock lock(metadata_mutex);
    std::unordered_map<String, String> metadatas;

    for (const auto & path : file_paths)
    {
        auto metadata = readMetadataUnlocked(path, lock);
        metadata->ref_count = 0;
        WriteBufferFromOwnString buf;
        metadata->serialize(buf);
        metadatas[path] = buf.str();
    }

    return metadatas;
}

MetadataTransactionPtr MetadataStorageFromDisk::createTransaction()
{
    return std::make_shared<MetadataStorageFromDiskTransaction>(*this);
}

bool MetadataStorageFromDisk::supportWritingWithAppend() const
{
    return true;
}

StoredObjects MetadataStorageFromDisk::getStorageObjects(const std::string & path) const
{
    return readMetadata(path)->objects;
}

uint32_t MetadataStorageFromDisk::getHardlinkCount(const std::string & path) const
{
    return readMetadata(path)->ref_count;
}

void MetadataStorageFromDisk::startup()
{
    objects_to_remove->load();
}

IMetadataStorage::BlobsToRemove MetadataStorageFromDisk::getBlobsToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count)
{
    BlobsToRemove blobs_to_remove;
    for (const auto & blob : objects_to_remove->takeFirst(max_count))
        blobs_to_remove[blob] = {cluster->getLocalLocation()};

    return blobs_to_remove;
}

int64_t MetadataStorageFromDisk::recordAsRemoved(const StoredObjects & blobs)
{
    return objects_to_remove->markAsRemoved(blobs);
}

int64_t MetadataStorageFromDisk::getDeadBlobsQueueEstimate()
{
    return static_cast<int64_t>(objects_to_remove->size());
}

MetadataStorageFromDiskTransaction::MetadataStorageFromDiskTransaction(MetadataStorageFromDisk & metadata_storage_)
    : metadata_storage(metadata_storage_)
{
}

void MetadataStorageFromDiskTransaction::commit(const TransactionCommitOptionsVariant & options)
{
    if (!std::holds_alternative<NoCommitOptions>(options))
        throwNotImplemented();

    {
        std::unique_lock lock(metadata_storage.metadata_mutex);
        operations.commit();
    }

    operations.finalize();

    if (!objects_to_remove.empty())
        metadata_storage.objects_to_remove->submitForRemoval(objects_to_remove);
}

TransactionCommitOutcomeVariant MetadataStorageFromDiskTransaction::tryCommit(const TransactionCommitOptionsVariant & options)
{
    if (!std::holds_alternative<NoCommitOptions>(options))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Metadata storage from disk supports only tryCommit without options");

    commit(NoCommitOptions{});
    return true;
}

void MetadataStorageFromDiskTransaction::writeStringToFile(
     const std::string & path,
     const std::string & data)
{
    operations.addOperation(std::make_unique<WriteFileOperation>(path, data, *metadata_storage.getDisk(), sync_metadata));
}

void MetadataStorageFromDiskTransaction::writeInlineDataToFile(
     const std::string & path,
     const std::string & data)
{
    operations.addOperation(std::make_unique<WriteInlineDataOperation>(path, data, metadata_storage.compatible_key_prefix, *metadata_storage.getDisk(), sync_metadata));
}

void MetadataStorageFromDiskTransaction::setLastModified(const std::string & path, const Poco::Timestamp & timestamp)
{
    operations.addOperation(std::make_unique<SetLastModifiedOperation>(path, timestamp, *metadata_storage.getDisk()));
}

void MetadataStorageFromDiskTransaction::unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects)
{
    operations.addOperation(std::make_unique<UnlinkFileOperation>(path, if_exists, should_remove_objects, metadata_storage.compatible_key_prefix, *metadata_storage.getDisk(), objects_to_remove, sync_metadata));
}

void MetadataStorageFromDiskTransaction::removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects)
{
    operations.addOperation(std::make_unique<RemoveRecursiveOperation>(path, should_remove_objects, metadata_storage.compatible_key_prefix, *metadata_storage.getDisk(), objects_to_remove, sync_metadata));
}

void MetadataStorageFromDiskTransaction::createHardLink(const std::string & path_from, const std::string & path_to)
{
    operations.addOperation(std::make_unique<CreateHardlinkOperation>(path_from, path_to, metadata_storage.compatible_key_prefix, *metadata_storage.disk, sync_metadata));
}

void MetadataStorageFromDiskTransaction::createDirectory(const std::string & path)
{
    operations.addOperation(std::make_unique<CreateDirectoryOperation>(path, *metadata_storage.getDisk()));
}

void MetadataStorageFromDiskTransaction::createDirectoryRecursive(const std::string & path)
{
    operations.addOperation(std::make_unique<CreateDirectoryRecursiveOperation>(path, *metadata_storage.getDisk()));
}

void MetadataStorageFromDiskTransaction::removeDirectory(const std::string & path)
{
    operations.addOperation(std::make_unique<RemoveDirectoryOperation>(path, *metadata_storage.getDisk()));
}

void MetadataStorageFromDiskTransaction::moveFile(const std::string & path_from, const std::string & path_to)
{
    operations.addOperation(std::make_unique<MoveFileOperation>(path_from, path_to, *metadata_storage.getDisk()));
}

void MetadataStorageFromDiskTransaction::moveDirectory(const std::string & path_from, const std::string & path_to)
{
    operations.addOperation(std::make_unique<MoveDirectoryOperation>(path_from, path_to, *metadata_storage.getDisk()));
}

void MetadataStorageFromDiskTransaction::replaceFile(const std::string & path_from, const std::string & path_to)
{
    operations.addOperation(std::make_unique<ReplaceFileOperation>(path_from, path_to, metadata_storage.compatible_key_prefix, *metadata_storage.getDisk(), objects_to_remove, sync_metadata));
}

void MetadataStorageFromDiskTransaction::setReadOnly(const std::string & path)
{
    operations.addOperation(std::make_unique<SetReadonlyFileOperation>(path, metadata_storage.compatible_key_prefix, *metadata_storage.getDisk(), sync_metadata));
}

void MetadataStorageFromDiskTransaction::createMetadataFile(const std::string & path, const StoredObjects & objects)
{
    operations.addOperation(std::make_unique<RewriteFileOperation>(path, objects, metadata_storage.compatible_key_prefix, *metadata_storage.disk, objects_to_remove, sync_metadata));
}

void MetadataStorageFromDiskTransaction::addBlobToMetadata(const std::string & path, const StoredObject & object)
{
    operations.addOperation(std::make_unique<AddBlobOperation>(path, object, metadata_storage.compatible_key_prefix, *metadata_storage.disk, objects_to_remove, sync_metadata));
}

void MetadataStorageFromDiskTransaction::truncateFile(const std::string & src_path, size_t target_size)
{
    operations.addOperation(std::make_unique<TruncateMetadataFileOperation>(src_path, target_size, metadata_storage.compatible_key_prefix, *metadata_storage.getDisk(), objects_to_remove, sync_metadata));
}

ObjectStorageKey MetadataStorageFromDiskTransaction::generateObjectKeyForPath(const std::string & /*path*/)
{
    return metadata_storage.key_generator->generate();
}

StoredObjects MetadataStorageFromDiskTransaction::getSubmittedForRemovalBlobs()
{
    return objects_to_remove;
}

}
