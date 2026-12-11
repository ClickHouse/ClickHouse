#pragma once

#include "config.h"

#if USE_SSL

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <string>

namespace DB
{

class MetadataStorageWithPathWrapperTransaction final : public IMetadataTransaction
{
private:
    MetadataTransactionPtr delegate;
    std::string metadata_path;

    [[nodiscard]] String wrappedPath(const String & path) const { return wrappedPath(metadata_path, path); }

public:
    static String wrappedPath(const String & path_wrapper, const String & path)
    {
        // if path starts_with metadata_path -> got already wrapped path
        if (!path_wrapper.empty() && path.starts_with(path_wrapper))
            return path;

        return path_wrapper + path;
    }

    static String unwrapPath(const String & path_wrapper, const String & path)
    {
        /// If path does not start with the wrap prefix -> it was not wrapped.
        if (path_wrapper.empty() || !path.starts_with(path_wrapper))
            return path;

        return path.substr(path_wrapper.size());
    }

    MetadataStorageWithPathWrapperTransaction(MetadataTransactionPtr delegate_, const std::string & metadata_path_)
        : delegate(std::move(delegate_))
        , metadata_path(metadata_path_)
    {
    }

    ~MetadataStorageWithPathWrapperTransaction() override = default;

    void commit(const TransactionCommitOptionsVariant & options) final
    {
        delegate->commit(options);
    }

    TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) override
    {
        return delegate->tryCommit(options);
    }

    void writeStringToFile(const std::string & path, const std::string & data) override
    {
        delegate->writeStringToFile(wrappedPath(path), data);
    }

    void writeInlineDataToFile(const std::string & path, const std::string & data) override
    {
        delegate->writeInlineDataToFile(wrappedPath(path), data);
    }

    void createMetadataFile(const std::string & path, const StoredObjects & objects) override
    {
        delegate->createMetadataFile(wrappedPath(path), objects);
    }

    void addBlobToMetadata(const std::string & path, const StoredObject & object) override
    {
        delegate->addBlobToMetadata(wrappedPath(path), object);
    }

    void setLastModified(const std::string & path, const Poco::Timestamp & timestamp) override
    {
        delegate->setLastModified(wrappedPath(path), timestamp);
    }

    void setReadOnly(const std::string & path) override
    {
        delegate->setReadOnly(wrappedPath(path));
    }

    void unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects) override
    {
        delegate->unlinkFile(wrappedPath(path), if_exists, should_remove_objects);
    }

    void createDirectory(const std::string & path) override
    {
        delegate->createDirectory(wrappedPath(path));
    }

    void createDirectoryRecursive(const std::string & path) override
    {
        delegate->createDirectoryRecursive(wrappedPath(path));
    }

    void removeDirectory(const std::string & path) override
    {
        delegate->removeDirectory(wrappedPath(path));
    }

    void removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects) override
    {
        auto unwrapped_should_remove_objects = [wrapper = metadata_path, should_remove_objects](const String & relative_path)
        {
            return should_remove_objects(unwrapPath(wrapper, relative_path));
        };

        delegate->removeRecursive(wrappedPath(path), unwrapped_should_remove_objects);
    }

    void expectDirectoryIdentity(const std::string & path, const std::string & identity) override
    {
        delegate->expectDirectoryIdentity(wrappedPath(path), identity);
    }

    void createHardLink(const std::string & path_from, const std::string & path_to) override
    {
        delegate->createHardLink(wrappedPath(path_from), wrappedPath(path_to));
    }

    void moveFile(const std::string & path_from, const std::string & path_to) override
    {
        delegate->moveFile(wrappedPath(path_from), wrappedPath(path_to));
    }

    void moveDirectory(const std::string & path_from, const std::string & path_to) override
    {
        delegate->moveDirectory(wrappedPath(path_from), wrappedPath(path_to));
    }

    void replaceFile(const std::string & path_from, const std::string & path_to) override
    {
        delegate->replaceFile(wrappedPath(path_from), wrappedPath(path_to));
    }

    void truncateFile(const std::string & src_path, size_t size) override
    {
        delegate->truncateFile(wrappedPath(src_path), size);
    }

    ObjectStorageKey generateObjectKeyForPath(const std::string & path) override { return delegate->generateObjectKeyForPath(path); }
    void recordBlobsReplication(const StoredObject & blob, const Locations & missing_locations) override { delegate->recordBlobsReplication(blob, missing_locations); }
    StoredObjects getSubmittedForRemovalBlobs() override { return delegate->getSubmittedForRemovalBlobs(); }
    BatchIds getSubmittedForRemovalBatches() override { return delegate->getSubmittedForRemovalBatches(); }
    [[nodiscard]] bool hasAbandonedRollback() const override { return delegate->hasAbandonedRollback(); }
};

class MetadataStorageWithPathWrapper final : public IMetadataStorage
{
private:
    MetadataStoragePtr delegate;
    std::string metadata_path;
    std::string metadata_absolute_path;

    [[nodiscard]] String wrappedPath(const String & path) const { return MetadataStorageWithPathWrapperTransaction::wrappedPath(metadata_path, path); }
    [[nodiscard]] Strings wrappedPaths(const Strings & paths) const
    {
        Strings wrapped_paths;
        wrapped_paths.reserve(paths.size());

        for (const auto & path : paths)
            wrapped_paths.push_back(wrappedPath(path));

        return wrapped_paths;
    }

public:
    MetadataStorageWithPathWrapper(MetadataStoragePtr delegate_, const std::string & metadata_path_)
        : delegate(std::move(delegate_))
        , metadata_path(metadata_path_)
        , metadata_absolute_path(wrappedPath(delegate->getPath()))
    {
    }

    MetadataTransactionPtr createTransaction() override
    {
        return std::make_shared<MetadataStorageWithPathWrapperTransaction>(delegate->createTransaction(), metadata_path);
    }

    [[nodiscard]] const std::string & getPath() const override
    {
        return metadata_absolute_path;
    }

    [[nodiscard]] MetadataStorageType getType() const override { return delegate->getType(); }

    /// Metadata on disk for an empty file can store empty list of blobs and size=0
    [[nodiscard]] bool supportsEmptyFilesWithoutBlobs() const override { return delegate->supportsEmptyFilesWithoutBlobs(); }

    [[nodiscard]] bool supportsInlineData() const override { return delegate->supportsInlineData(); }

    [[nodiscard]] bool appliesOperationsEagerly() const override { return delegate->appliesOperationsEagerly(); }

    void registerPathSharedWithOtherServers(const std::string & path, SharedPathWriterPtr writer) override
    {
        delegate->registerPathSharedWithOtherServers(wrappedPath(path), std::move(writer));
    }

    [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> getListedStateTime() const override { return delegate->getListedStateTime(); }

    [[nodiscard]] bool areBlobPathsRandom() const override
    {
        return delegate->areBlobPathsRandom();
    }

    [[nodiscard]] bool existsFile(const std::string & path) const override
    {
        return delegate->existsFile(wrappedPath(path));
    }

    [[nodiscard]] bool existsDirectory(const std::string & path) const override
    {
        return delegate->existsDirectory(wrappedPath(path));
    }

    [[nodiscard]] bool existsFileOrDirectory(const std::string & path) const override
    {
        return delegate->existsFileOrDirectory(wrappedPath(path));
    }

    [[nodiscard]] uint64_t getFileSize(const String & path) const override
    {
        return delegate->getFileSize(wrappedPath(path));
    }

    [[nodiscard]] Poco::Timestamp getLastModified(const std::string & path) const override
    {
        return delegate->getLastModified(wrappedPath(path));
    }

    [[nodiscard]] time_t getLastChanged(const std::string & path) const override
    {
        return delegate->getLastChanged(wrappedPath(path));
    }

    [[nodiscard]] bool supportsStat() const override { return delegate->supportsStat(); }

    [[nodiscard]] struct stat stat(const String & path) const override { return delegate->stat(wrappedPath(path)); }

    [[nodiscard]] std::vector<std::string> listDirectory(const std::string & path) const override
    {
        return delegate->listDirectory(wrappedPath(path));
    }

    [[nodiscard]] DirectoryIteratorPtr iterateDirectory(const std::string & path) const override
    {
        return delegate->iterateDirectory(wrappedPath(path));
    }

    [[nodiscard]] std::string readFileToString(const std::string & path) const override
    {
        return delegate->readFileToString(wrappedPath(path));
    }

    [[nodiscard]] std::string readInlineDataToString(const std::string & path) const override
    {
        return delegate->readInlineDataToString(wrappedPath(path));
    }

    [[nodiscard]] std::unordered_map<String, String> getSerializedMetadata(const std::vector<String> & file_paths) const override
    {
        return delegate->getSerializedMetadata(wrappedPaths(file_paths));
    }

    [[nodiscard]] uint32_t getHardlinkCount(const std::string & path) const override
    {
        return delegate->getHardlinkCount(wrappedPath(path));
    }

    [[nodiscard]] StoredObjects getStorageObjects(const std::string & path) const override
    {
        return delegate->getStorageObjects(wrappedPath(path));
    }

    [[nodiscard]] std::optional<std::string> getDirectoryIdentity(const std::string & path) const override
    {
        return delegate->getDirectoryIdentity(wrappedPath(path));
    }

    [[nodiscard]] bool isReadOnly() const override
    {
        return delegate->isReadOnly();
    }

    [[nodiscard]] bool isRemote() const override
    {
        return delegate->isRemote();
    }

    void updateCache(const std::vector<std::string> & paths, bool recursive, bool enforce_fresh, std::string * serialized_cache_update_description) override
    {
        delegate->updateCache(wrappedPaths(paths), recursive, enforce_fresh, serialized_cache_update_description);
    }

    void updateCacheFromSerializedDescription(const std::string & serialized_cache_update_description) override
    {
        delegate->updateCacheFromSerializedDescription(serialized_cache_update_description);
    }

    void invalidateCache(const std::string & path) override
    {
        delegate->invalidateCache(wrappedPath(path));
    }

    void dropCache() override
    {
        delegate->dropCache();
    }

    BlobsToRemove getBlobsToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count) override
    {
        return delegate->getBlobsToRemove(cluster, max_count);
    }

    BatchesToRemove getBatchesToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count) override
    {
        return delegate->getBatchesToRemove(cluster, max_count);
    }

    int64_t recordAsRemoved(const StoredObjects & blobs) override
    {
        return delegate->recordAsRemoved(blobs);
    }

    int64_t recordBatchesAsRemoved(const BatchesToRemove & batches) override
    {
        return delegate->recordBatchesAsRemoved(batches);
    }

    [[nodiscard]] bool hasPendingRemovalBlobs(const StoredObjects & blobs) const override
    {
        return delegate->hasPendingRemovalBlobs(blobs);
    }

    [[nodiscard]] bool hasPendingRemovalBatches(const BatchIds & batch_ids) const override
    {
        return delegate->hasPendingRemovalBatches(batch_ids);
    }

    [[nodiscard]] bool hasDeadBlobsQueue() const override
    {
        return delegate->hasDeadBlobsQueue();
    }

    void setDeadBlobsQueuedCallback(std::function<void()> callback) override
    {
        delegate->setDeadBlobsQueuedCallback(std::move(callback));
    }

    BlobsToReplicate getBlobsToReplicate(const ClusterConfigurationPtr & cluster, int64_t max_count) override
    {
        return delegate->getBlobsToReplicate(cluster, max_count);
    }

    int64_t recordAsReplicated(const BlobsToReplicate & blobs) override
    {
        return delegate->recordAsReplicated(blobs);
    }

    [[nodiscard]] bool hasMissingBlobsQueue() const override
    {
        return delegate->hasMissingBlobsQueue();
    }
};

}

#endif
