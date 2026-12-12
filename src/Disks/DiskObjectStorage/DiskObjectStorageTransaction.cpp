#include <base/pathToString.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/DiskObjectStorageTransaction.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ForkWriteBuffer.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteSettings.h>
#if ENABLE_DISTRIBUTED_CACHE
#include <DistributedCache/Utils.h>
#endif
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Disks/IO/WriteBufferInlineOrBlob.h>
#include <Disks/WriteMode.h>
#include <Disks/IDisk.h>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Logger.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/setThreadName.h>
#include <Common/ThreadStatus.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/defines.h>

#include <cstddef>
#include <memory>
#include <ranges>
#include <vector>

namespace ProfileEvents
{
    extern const Event DiskObjectStorageWaitBlobRemovalMicroseconds;
}

namespace DB
{

namespace FailPoints
{
    extern const char smt_insert_fake_hardware_error[];
    extern const char disk_object_storage_fail_commit_metadata_transaction[];
    extern const char disk_object_storage_fail_precommit_metadata_transaction[];
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int FAULT_INJECTED;
}

void DiskObjectStorageTransaction::waitBlobRemoval(const StoredObjects & blobs, const BatchIds & batches) const
{
    try
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::DiskObjectStorageWaitBlobRemovalMicroseconds);
        for (size_t i = 0; i < 100 && (metadata_storage->hasPendingRemovalBlobs(blobs) || metadata_storage->hasPendingRemovalBatches(batches)); ++i)
            blob_killer->triggerAndWait();

        if (watch.elapsed() > 100'000)
            LOG_TRACE(getLogger("DiskObjectStorageTransaction"), "Waiting for blob removal took {} ms", watch.elapsed() / 1000);
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("DiskObjectStorageTransaction"));
    }
}

DiskObjectStorageTransaction::DiskObjectStorageTransaction(
    ClusterConfigurationPtr cluster_,
    MetadataStoragePtr metadata_storage_,
    ObjectStorageRouterPtr object_storages_,
    BlobKillerThreadPtr blob_killer_,
    std::shared_ptr<ThreadPool> copy_object_pool_,
    bool wait_blob_removal_)
    : cluster(std::move(cluster_))
    , metadata_storage(std::move(metadata_storage_))
    , object_storages(std::move(object_storages_))
    , blob_killer(std::move(blob_killer_))
    , copy_object_pool(std::move(copy_object_pool_))
    , wait_blob_removal(wait_blob_removal_)
    , metadata_transaction(metadata_storage->createTransaction())
{
}

MultipleDisksObjectStorageTransaction::MultipleDisksObjectStorageTransaction(
    ClusterConfigurationPtr source_cluster_,
    MetadataStoragePtr source_metadata_storage_,
    ObjectStorageRouterPtr source_object_storages_,
    ClusterConfigurationPtr destination_cluster_,
    MetadataStoragePtr destination_metadata_storage_,
    ObjectStorageRouterPtr destination_object_storages_,
    std::shared_ptr<ThreadPool> copy_object_pool_)
    : DiskObjectStorageTransaction(destination_cluster_, destination_metadata_storage_, destination_object_storages_, /*blob_killer=*/nullptr, std::move(copy_object_pool_), /*wait_blob_removal=*/false)
    , source_cluster(std::move(source_cluster_))
    , source_metadata_storage(std::move(source_metadata_storage_))
    , source_object_storages(std::move(source_object_storages_))
{
}

void DiskObjectStorageTransaction::addOperation(std::function<void(MetadataTransactionPtr tx)> op)
{
    if (metadata_storage->appliesOperationsEagerly())
        op(metadata_transaction);
    else
        operations_to_execute.push_back(std::move(op));
}

void DiskObjectStorageTransaction::createDirectory(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->createDirectory(path);
    });
}

void DiskObjectStorageTransaction::createDirectories(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->createDirectoryRecursive(path);
    });
}

void DiskObjectStorageTransaction::moveDirectory(const std::string & from_path, const std::string & to_path)
{
    addOperation([from_path, to_path](MetadataTransactionPtr tx)
    {
        tx->moveDirectory(from_path, to_path);
    });
}

void DiskObjectStorageTransaction::moveFile(const String & from_path, const String & to_path)
{
    addOperation([from_path, to_path](MetadataTransactionPtr tx)
    {
        tx->moveFile(from_path, to_path);
    });
}

void DiskObjectStorageTransaction::truncateFile(const String & path, size_t size)
{
    addOperation([path, size](MetadataTransactionPtr tx)
    {
        tx->truncateFile(path, size);
    });
}

void DiskObjectStorageTransaction::incrementBlobRefCount(const std::string & blob)
{
    addOperation([blob](MetadataTransactionPtr tx)
    {
        tx->incrementBlobRefCount(blob);
    });
}

void DiskObjectStorageTransaction::decrementBlobRefCount(const std::string & blob)
{
    addOperation([blob](MetadataTransactionPtr tx)
    {
        tx->decrementBlobRefCount(blob);
    });
}

void DiskObjectStorageTransaction::replaceFile(const std::string & from_path, const std::string & to_path)
{
    addOperation([from_path, to_path](MetadataTransactionPtr tx)
    {
        tx->replaceFile(from_path, to_path);
    });
}

void DiskObjectStorageTransaction::removeFile(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->unlinkFile(path, /*if_exists=*/false, /*should_remove_objects=*/true);
    });
}

void DiskObjectStorageTransaction::removeSharedFile(const std::string & path, bool keep_shared_data)
{
    addOperation([path, keep_shared_data](MetadataTransactionPtr tx)
    {
        tx->unlinkFile(path, /*if_exists=*/false, /*should_remove_objects=*/!keep_shared_data);
    });
}

void DiskObjectStorageTransaction::removeSharedRecursive(
    const std::string & path, bool keep_all_shared_data, const NameSet & file_names_remove_metadata_only)
{
    if (!keep_all_shared_data && file_names_remove_metadata_only.empty())
    {
        addOperation([path](MetadataTransactionPtr tx)
        {
            tx->removeRecursive(path, /*should_remove_objects=*/nullptr);
        });
    }
    else
    {
        addOperation([path, keep_all_shared_data, file_names_remove_metadata_only](MetadataTransactionPtr tx)
        {
            tx->removeRecursive(path, /*should_remove_objects=*/[keep_all_shared_data, file_names_remove_metadata_only](const std::string & relative_path)
            {
                return !keep_all_shared_data && !file_names_remove_metadata_only.contains(relative_path);
            });
        });
    }
}

void DiskObjectStorageTransaction::removeSharedFileIfExists(const std::string & path, bool keep_shared_data)
{
    addOperation([path, keep_shared_data](MetadataTransactionPtr tx)
    {
        tx->unlinkFile(path, /*if_exists=*/true, /*should_remove_objects=*/!keep_shared_data);
    });
}

void DiskObjectStorageTransaction::removeDirectory(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->removeDirectory(path);
    });
}

void DiskObjectStorageTransaction::removeRecursive(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->removeRecursive(path, /*should_remove_objects=*/nullptr);
    });
}

void DiskObjectStorageTransaction::removeFileIfExists(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->unlinkFile(path, /*if_exists=*/true, /*should_remove_objects*/true);
    });
}

void DiskObjectStorageTransaction::removeSharedFiles(const RemoveBatchRequest & files, bool keep_all_batch_data, const NameSet & file_names_remove_metadata_only)
{
    for (const auto & [path, if_exists] : files)
    {
        /// `path` is a logical `IDisk` path, `/`-separated on every platform, so take its last component
        /// as a string rather than through `std::filesystem`: on Windows that would decode the name
        /// through the active code page and split it at `\` as well.
        const size_t last_slash = path.rfind('/');
        const std::string file_name = last_slash == std::string::npos ? path : path.substr(last_slash + 1);
        const bool should_remove_objects = !keep_all_batch_data && !file_names_remove_metadata_only.contains(file_name);
        addOperation([path, if_exists, should_remove_objects](MetadataTransactionPtr tx)
        {
            tx->unlinkFile(path, if_exists, should_remove_objects);
        });
    }
}

std::unique_ptr<WriteBufferFromFileBase> DiskObjectStorageTransaction::writeFileWithAutoCommit(
    const std::string & path,
    size_t buf_size,
    WriteMode mode,
    const WriteSettings & settings)
{
    return writeFileImpl(/*autocommit=*/true, path, buf_size, mode, settings);
}

std::unique_ptr<WriteBufferFromFileBase> DiskObjectStorageTransaction::writeFile(
    const std::string & path,
    size_t buf_size,
    WriteMode mode,
    const WriteSettings & settings)
{
    return writeFileImpl(/*autocommit=*/false, path, buf_size, mode, settings);
}

std::unique_ptr<WriteBufferFromFileBase> DiskObjectStorageTransaction::writeFileImpl(
    bool autocommit,
    const std::string & path,
    size_t buf_size,
    WriteMode mode,
    const WriteSettings & settings)
{
    LOG_TEST(getLogger("DiskObjectStorageTransaction"), "write file {} mode {} autocommit {}", path, mode, autocommit);

    /// NOTE: We check it here and not after writing blob because in case of plain/plain-rewritable metadata storages
    ///       undo of disk tx will actually remove existing data.
    if (mode == WriteMode::Append && !metadata_storage->supportWritingWithAppend())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Disk does not support WriteMode::Append");

    StoredObject object(metadata_transaction->generateObjectKeyForPath(path).serialize(), path);
    auto enabled_locations = cluster->getEnabledLocations();

    /// Does metadata_storage support empty files without actual blobs in the object_storage?
    const bool create_blob_if_empty = !metadata_storage->supportsEmptyFilesWithoutBlobs();

    /// Builds the blob write stack; deferred so a fully inline write never touches the object storage.
    auto create_blob_buffer = [disk_tx = shared_from_this(), path, object, buf_size, write_settings = settings, enabled_locations]() mutable -> std::unique_ptr<WriteBuffer>
    {
        ForkWriteBuffer::WriteBufferPtrs writers;
        for (const auto & location : enabled_locations)
        {
            std::unique_ptr<WriteBufferFromFileBase> writer;

            if (location == disk_tx->cluster->getLocalLocation())
            {
                ObjectStoragePtr object_storage = disk_tx->object_storages->takePointingTo(location);

                #if ENABLE_DISTRIBUTED_CACHE
                    bool use_distributed_cache = disk_tx->metadata_storage->mayCacheByObjectPath()
                        && DistributedCache::canUseDistributedCacheForWrite(write_settings, *object_storage);
                #endif

                writer = object_storage->writeObject(
                    object,
                    /// We always use mode Rewrite because we simulate append using metadata and different files
                    WriteMode::Rewrite,
                    /*attributes=*/std::nullopt,
                    buf_size,
                    write_settings);

                #if ENABLE_DISTRIBUTED_CACHE
                    if (use_distributed_cache)
                        writer = DistributedCache::writeWithDistributedCache(path, object, write_settings, *object_storage, std::move(writer));
                #endif
            }
            else
            {
                writer = disk_tx->object_storages->takePointingTo(location)->writeObject(
                    object,
                    /// We always use mode Rewrite because we simulate append using metadata and different files
                    WriteMode::Rewrite,
                    /*attributes=*/std::nullopt,
                    buf_size,
                    write_settings);
            }

            writers.push_back(std::move(writer));
            disk_tx->written_blobs[location].push_back(object);
        }

        return std::make_unique<ForkWriteBuffer>(std::move(writers));
    };

    /// This callback called in WriteBuffer finalize method -- only there we actually know
    /// how many bytes were written (or, for a small enough file, the content to store inline).
    /// We don't control when this finalize method will be called
    /// so here we just modify operation itself, but don't execute anything (and don't modify metadata transaction).
    /// Otherwise it's possible to get reorder of operations, like:
    /// tx->createDirectory(xxx) -- will add metadata operation in execute
    /// buf1 = tx->writeFile(xxx/yyy.bin)
    /// buf2 = tx->writeFile(xxx/zzz.bin)
    /// ...
    /// buf1->finalize() // shouldn't do anything with metadata operations, just memorize what to do
    /// tx->commit()
    auto create_metadata_callback = [disk_tx = shared_from_this(), path, replicated_locations = enabled_locations, mode, object, autocommit, create_blob_if_empty](FinalizeResult result) mutable
    {
        if (auto * inline_data = std::get_if<InlineData>(&result))
        {
            /// Inline content lives in the metadata itself: no blob, nothing to replicate.
            disk_tx->addOperation([path, data = std::move(inline_data->data)](MetadataTransactionPtr tx)
            {
                tx->writeInlineDataToFile(path, data);
            });

            if (autocommit)
                disk_tx->commit();
            return;
        }

        object.bytes_size = std::get<WrittenBlob>(result).bytes_count;

        /// Locations to which blobs were not originally copied should be marked as missing.
        auto missing_locations = disk_tx->cluster->findComplement(replicated_locations);
        disk_tx->addOperation([object, mode, create_blob_if_empty, blob_replication = std::move(missing_locations)](MetadataTransactionPtr tx)
        {
            if (mode == WriteMode::Rewrite)
            {
                if (object.bytes_size > 0 || create_blob_if_empty)
                {
                    LOG_TEST(getLogger("DiskObjectStorageTransaction"), "Writing blob for path {}, key {}, size {}", object.local_path, object.remote_path, object.bytes_size);
                    tx->recordBlobsReplication(object, blob_replication);
                    tx->createMetadataFile(object.local_path, {object});
                }
                else
                {
                    LOG_TRACE(getLogger("DiskObjectStorageTransaction"), "Skipping writing empty blob for path {}, key {}", object.local_path, object.remote_path);
                    tx->createMetadataFile(object.local_path, {});
                }
            }
            else
            {
                if (object.bytes_size > 0 || create_blob_if_empty)
                    tx->recordBlobsReplication(object, blob_replication);

                /// Even if not create_blob_if_empty and size is 0, we still need to add metadata just to make sure that a file gets created if this is the 1st append
                tx->addBlobToMetadata(object.local_path, object);
            }
        });

        if (autocommit)
            disk_tx->commit();
    };

    /// A synced write buffer also needs the metadata file committing this path to its blobs synced.
    /// An autocommit write has already committed that file when the buffer reports the intent;
    /// every other write records it later, in commit, so the two take different routes.
    auto sync_metadata_callback = [disk_tx = shared_from_this(), path, autocommit]()
    {
        if (autocommit)
            disk_tx->syncCommittedMetadataFile(path);
        else
            disk_tx->requestMetadataFileSync();
    };

    /// Defer the inline-vs-blob decision until the size is known (see `WriteBufferInlineOrBlob`).
    const size_t max_inline_bytes
        = (mode == WriteMode::Rewrite && metadata_storage->supportsInlineData()) ? settings.inline_file_max_bytes : 0;
    return std::make_unique<WriteBufferInlineOrBlob>(
        path,
        max_inline_bytes,
        create_blob_if_empty,
        std::move(create_blob_buffer),
        std::move(create_metadata_callback),
        std::move(sync_metadata_callback),
        buf_size);
}

void DiskObjectStorageTransaction::requestMetadataFileSync()
{
    sync_metadata.store(true, std::memory_order_relaxed);
}

void DiskObjectStorageTransaction::syncCommittedMetadataFile(const std::string & path)
{
    metadata_storage->syncMetadataFile(path);
}

void DiskObjectStorageTransaction::recordBlobReplication(const StoredObject & object, const Locations & missing_locations)
{
    addOperation([object, missing_locations](MetadataTransactionPtr tx)
    {
        tx->recordBlobsReplication(object, missing_locations);
    });
}

void DiskObjectStorageTransaction::submitBlobForRemoval(const std::string & remote_path)
{
    addOperation([remote_path](MetadataTransactionPtr tx)
    {
        tx->submitBlobForRemoval(remote_path);
    });
}

/// This function is a simplified and adapted version of DiskObjectStorageTransaction::writeFile().
/// TODO: Remove it and use regular writeFile everywhere.
void DiskObjectStorageTransaction::writeFileUsingBlobWritingFunction(
    const String & path, WriteMode mode, WriteBlobFunction && write_blob_function)
{
    const Location local_location = cluster->getLocalLocation();
    const auto local_object_storage = object_storages->takePointingTo(local_location);

    StoredObject object(metadata_transaction->generateObjectKeyForPath(path).serialize(), path);
    written_blobs[local_location].push_back(object);

    /// See DiskObjectStorage::getBlobPath().
    Strings blob_path;
    blob_path.reserve(2);
    blob_path.emplace_back(object.remote_path);
    String objects_namespace = local_object_storage->getObjectsNamespace();
    if (!objects_namespace.empty())
        blob_path.emplace_back(objects_namespace);

    /// We always use mode Rewrite because we simulate append using metadata and different files
    object.bytes_size = std::move(write_blob_function)(blob_path, WriteMode::Rewrite, /*object_attributes=*/std::nullopt);

    LocationSet written_locations{local_location};
    for (const auto & location : cluster->getEnabledLocations())
        if (written_locations.insert(location).second)
            written_blobs[location].push_back(object);

    {
        const ReadSettings read_settings = getReadSettings();
        const WriteSettings write_settings = getWriteSettings();
        ThreadPoolCallbackRunnerLocal<void> runner(*copy_object_pool, ThreadName::DISK_OBJECT_STORAGE_WRITE_BLOB);
        for (const auto & location : written_locations)
        {
            if (location == local_location)
                continue;

            runner.enqueueAndKeepTrack([&, location]
            {
                local_object_storage->copyObjectToAnotherObjectStorage(object, object, read_settings, write_settings, *object_storages->takePointingTo(location));
            });
        }
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    addOperation([object, mode, missing_locations = cluster->findComplement(std::move(written_locations))](MetadataTransactionPtr tx)
    {
        if (mode == WriteMode::Rewrite)
        {
            LOG_TEST(getLogger("DiskObjectStorageTransaction"), "Writing blob for path {}, key {}, size {}", object.local_path, object.remote_path, object.bytes_size);
            tx->recordBlobsReplication(object, missing_locations);
            tx->createMetadataFile(object.local_path, {object});
        }
        else
        {
            tx->recordBlobsReplication(object, missing_locations);
            tx->addBlobToMetadata(object.local_path, object);
        }
    });
}

void DiskObjectStorageTransaction::createHardLink(const std::string & src_path, const std::string & dst_path)
{
    addOperation([src_path, dst_path](MetadataTransactionPtr tx)
    {
        tx->createHardLink(src_path, dst_path);
    });
}

void DiskObjectStorageTransaction::setReadOnly(const std::string & path)
{
    addOperation([path](MetadataTransactionPtr tx)
    {
        tx->setReadOnly(path);
    });
}

void DiskObjectStorageTransaction::setLastModified(const std::string & path, const Poco::Timestamp & timestamp)
{
    addOperation([path, timestamp](MetadataTransactionPtr tx)
    {
        tx->setLastModified(path, timestamp);
    });
}

void DiskObjectStorageTransaction::createFile(const std::string & path)
{
    if (metadata_storage->supportsEmptyFilesWithoutBlobs())
    {
        addOperation([path](MetadataTransactionPtr tx)
        {
            tx->createMetadataFile(path, /*objects=*/{});
        });
    }
    else
    {
        writeFile(path, 0, WriteMode::Rewrite, getWriteSettings())->finalize();
    }
}

void DiskObjectStorageTransaction::copyFileImpl(
    const MetadataStoragePtr & src_metadata_storage,
    const ClusterConfigurationPtr & src_cluster,
    const ObjectStorageRouterPtr & src_object_storages,
    const std::string & from_file_path,
    const std::string & to_file_path,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings)
{
    /// An inlined source file has no blobs to copy: route the content through writeFile, which
    /// re-inlines it when the destination supports that and uploads a blob otherwise.
    if (src_metadata_storage->supportsInlineData())
    {
        if (String inline_data = src_metadata_storage->readInlineDataToString(from_file_path); !inline_data.empty())
        {
            /// Inline data and blobs are mutually exclusive; a file carrying both would lose
            /// its blobs here.
            chassert(src_metadata_storage->getStorageObjects(from_file_path).empty());

            WriteSettings inline_write_settings = write_settings;
            inline_write_settings.inline_file_max_bytes = metadata_storage->supportsInlineData() ? inline_data.size() : 0;
            auto buf = writeFile(to_file_path, inline_data.size(), WriteMode::Rewrite, inline_write_settings);
            buf->write(inline_data.data(), inline_data.size());
            buf->finalize();
            return;
        }
    }

    /// Share the settings via shared_ptr so each task lambda captures a cheap refcount bump
    /// rather than a full copy of ReadSettings / WriteSettings.
    const auto shared_read_settings = std::make_shared<const ReadSettings>(read_settings);
    const auto shared_write_settings = std::make_shared<const WriteSettings>(write_settings);

    const auto blobs_to_copy = src_metadata_storage->getStorageObjects(from_file_path);
    const auto blobs_to_create = blobs_to_copy
                        | std::views::transform([&](const auto & from) { return StoredObject(metadata_transaction->generateObjectKeyForPath(to_file_path).serialize(), to_file_path, from.bytes_size); })
                        | std::ranges::to<StoredObjects>();

    const auto locations_for_writing = cluster->getEnabledLocations();
    const auto missing_locations = cluster->findComplement(locations_for_writing);
    const auto src_local_location = src_cluster->getLocalLocation();

    /// Pre-populate `written_blobs` sequentially so the parallel section does not race on it.
    for (const auto & location : locations_for_writing)
        for (const auto & dst_blob : blobs_to_create)
            written_blobs[location].push_back(dst_blob);

    /// Dispatch `copyObjectToAnotherObjectStorage` calls in parallel onto the disk-level pool.
    /// We can't reuse `IObjectStorage::getThreadPoolWriter()` here because the copy implementation
    /// itself submits onto that pool via `writeObject`, which would risk pool self-deadlock.
    /// `ThreadPoolCallbackRunnerLocal` drains tasks in its destructor, so on exception unwinding
    /// the captured state stays alive until in-flight workers complete.
    ThreadPoolCallbackRunnerLocal<void> runner(*copy_object_pool, ThreadName::DISK_OBJECT_STORAGE_COPY);

    for (const auto & location : locations_for_writing)
    {
        for (const auto [src_blob, dst_blob] : std::views::zip(blobs_to_copy, blobs_to_create))
        {
            runner.enqueueAndKeepTrack(
                [this, src_object_storages, src_blob, dst_blob, location, src_local_location, shared_read_settings, shared_write_settings]
                {
                    src_object_storages->takePointingTo(src_local_location)->copyObjectToAnotherObjectStorage(
                        src_blob, dst_blob, *shared_read_settings, *shared_write_settings, *object_storages->takePointingTo(location));
                });
        }
    }

    runner.waitForAllToFinishAndRethrowFirstError();

    if (blobs_to_create.empty() && !metadata_storage->supportsEmptyFilesWithoutBlobs())
    {
        writeFile(to_file_path, 0, WriteMode::Rewrite, write_settings)->finalize();
        return;
    }

    addOperation([blobs_to_create, missing_locations, to_file_path](MetadataTransactionPtr tx)
    {
        for (const auto & blob : blobs_to_create)
            tx->recordBlobsReplication(blob, missing_locations);

        tx->createMetadataFile(to_file_path, blobs_to_create);
    });
}

void DiskObjectStorageTransaction::copyFile(const std::string & from_file_path, const std::string & to_file_path, const ReadSettings & read_settings, const WriteSettings & write_settings)
{
    copyFileImpl(metadata_storage, cluster, object_storages, from_file_path, to_file_path, read_settings, write_settings);
}

void MultipleDisksObjectStorageTransaction::copyFile(const std::string & from_file_path, const std::string & to_file_path, const ReadSettings & read_settings, const WriteSettings & write_settings)
{
    copyFileImpl(source_metadata_storage, source_cluster, source_object_storages, from_file_path, to_file_path, read_settings, write_settings);
}

void DiskObjectStorageTransaction::commit()
{
    auto component_guard = Coordination::setCurrentComponent("DiskObjectStorageTransaction::commit");
    /// Before the replay loop: that is where the operations writing the metadata files are built,
    /// so they can only observe the intent if it is published first.
    metadata_transaction->setSyncMetadata(sync_metadata.load(std::memory_order_relaxed));
    chassert(operations_to_execute.empty() || !metadata_storage->appliesOperationsEagerly());
    for (size_t i = 0; i < operations_to_execute.size(); ++i)
    {
        try
        {
            operations_to_execute[i](metadata_transaction);
        }
        catch (...)
        {
            tryLogCurrentException(
                getLogger("DiskObjectStorageTransaction"),
                fmt::format("An error occurred while executing transaction's operation #{}", i));

            undo();

            throw;
        }
    }

    try
    {
        fiu_do_on(FailPoints::disk_object_storage_fail_commit_metadata_transaction,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "disk_object_storage_fail_commit_metadata_transaction");
        });

        metadata_transaction->commit(NoCommitOptions{});
    }
    catch (...)
    {
        undo();
        throw;
    }

    if (wait_blob_removal)
        waitBlobRemoval(metadata_transaction->getSubmittedForRemovalBlobs(), metadata_transaction->getSubmittedForRemovalBatches());

    operations_to_execute.clear();
    written_blobs.clear();
    LOG_TEST(getLogger("DiskObjectStorageTransaction"), "Transaction committed successfully");
}

TransactionCommitOutcomeVariant DiskObjectStorageTransaction::tryCommit(const TransactionCommitOptionsVariant & options)
{
    metadata_transaction->setSyncMetadata(sync_metadata.load(std::memory_order_relaxed));
    chassert(operations_to_execute.empty() || !metadata_storage->appliesOperationsEagerly());
    for (size_t i = 0; i < operations_to_execute.size(); ++i)
    {
        try
        {
            operations_to_execute[i](metadata_transaction);

            fiu_do_on(FailPoints::disk_object_storage_fail_precommit_metadata_transaction,
            {
                throw Coordination::Exception(Coordination::Error::ZOPERATIONTIMEOUT, "disk_object_storage_fail_precommit_metadata_transaction");
            });
        }
        catch (Exception & ex)
        {
            /// Reset metadata transaction, it will be refilled in operations_to_execute[i]->execute on the next retry if needed
            metadata_transaction = metadata_storage->createTransaction();

            ex.addMessage(fmt::format("While executing operation #{}", i));

            if (needRollbackBlobs(options))
                undo();

            throw;
        }
    }

    // disk_object_storage_fail_commit_metadata_transaction injects a fake hardware error before the commit attempt
    TransactionCommitOutcomeVariant outcome;
    fiu_do_on(FailPoints::disk_object_storage_fail_commit_metadata_transaction,
    {
        MetaInKeeperCommitOutcome result;
        result.code = Coordination::Error::ZOPERATIONTIMEOUT;
        outcome = result;
        LOG_ERROR(getLogger("DiskObjectStorageTransaction"), "Failpoint smt_insert_fake_hardware_error triggered");
    });

    if (std::get_if<MetaInKeeperCommitOutcome>(&outcome) == nullptr)
        outcome = metadata_transaction->tryCommit(options);

    // smt_insert_fake_hardware_error injects a fake hardware error after the commit attempt
    fiu_do_on(FailPoints::smt_insert_fake_hardware_error,
    {
        auto * result = std::get_if<MetaInKeeperCommitOutcome>(&outcome);
        result->code = Coordination::Error::ZOPERATIONTIMEOUT;
    });

    if (!isSuccessfulOutcome(outcome))
    {
        /// Reset metadata transaction, it will be refilled in operations_to_execute[i]->execute on the next retry if needed
        metadata_transaction = metadata_storage->createTransaction();

        if (canRollbackBlobs(options, outcome))
        {
            undo();
        }
        else
        {
            LOG_DEBUG(getLogger("DiskObjectStorageTransaction"),
                "Commit failed, but rollback of blobs is not needed. "
                "Transaction will be retried without rolling back blobs.");
        }

        return outcome;
    }

    if (wait_blob_removal)
        waitBlobRemoval(metadata_transaction->getSubmittedForRemovalBlobs(), metadata_transaction->getSubmittedForRemovalBatches());

    operations_to_execute.clear();
    written_blobs.clear();
    LOG_TEST(getLogger("DiskObjectStorageTransaction"), "Transaction committed successfully");

    return outcome;
}

void DiskObjectStorageTransaction::undo() noexcept
{
    /// Keep the retries of this cleanup when the query or merge is cancelled: nothing removes orphaned blobs later.
    ThreadStatus::QueryCancellationBlocker cancellation_blocker;

    for (const auto & [location, blobs] : written_blobs)
    {
        /// A decorator such as `CachedObjectStorage` removes only its own state for the blobs (the cache entries),
        /// so remove them through every layer down to the base object storage, which deletes them.
        /// Each layer is tried separately, so that a failure in a decorator does not leave the blobs in the base storage.
        ObjectStoragePtr object_storage;
        try
        {
            object_storage = object_storages->takePointingTo(location);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("DiskObjectStorageTransaction"), fmt::format("An error occurred during transaction cleanup from location '{}'", location));
        }

        for (; object_storage; object_storage = object_storage->getUnderlying())
        {
            try
            {
                object_storage->removeObjectsIfExist(blobs);
            }
            catch (...)
            {
                tryLogCurrentException(
                    getLogger("DiskObjectStorageTransaction"),
                    fmt::format("An error occurred during transaction cleanup from location '{}' in `{}`", location, object_storage->getName()));
            }
        }
    }

    operations_to_execute.clear();
    written_blobs.clear();
}

}
