#pragma once
#include <Common/logger_useful.h>
#include <Interpreters/StorageID.h>
#include <boost/noncopyable.hpp>
#include <unordered_set>
#include <mutex>

namespace DB
{
class ObjectStorageQueueMetadata;
using ObjectStorageQueueMetadataPtr = std::unique_ptr<ObjectStorageQueueMetadata>;

/**
 * A class to keep track of all S3(Azure/etc)Queue storages.
 * Its main purpose is to be able to shutdown such tables
 * before shutting down all other tables,
 * to avoid "Table is shutting down" exceptions during processing.
 */
class StreamingStorageRegistry final : private boost::noncopyable
{
public:
    static StreamingStorageRegistry & instance();

    void registerTable(const StorageID & storage);

    void unregisterTable(const StorageID & storage, bool if_exists = false);

    void renameTable(const StorageID & from, const StorageID & to, bool if_exists = false);

    void shutdown();

private:
    /// Identity-based hash: uses UUID when available, falls back to database+table name.
    /// This ensures that during batch renames (e.g., A↔B swap), each table
    /// is tracked by its stable identity (UUID) rather than its mutable name.
    struct IdentityHash
    {
        size_t operator()(const StorageID & storage_id) const;
    };

    struct IdentityEqual
    {
        bool operator()(const StorageID & lhs, const StorageID & rhs) const;
    };

    const LoggerPtr log = getLogger("StreamingStorageRegistry");
    bool shutdown_called = false;
    std::mutex mutex;
    std::unordered_set<StorageID, IdentityHash, IdentityEqual> storages;
};

/*
 * A class which storages objects of ObjectStorageQueueMetadata
 * because they can be shared between different Queue tables on the same server
 * in case they share the same keeper path.
 */
class ObjectStorageQueueMetadataFactory final : private boost::noncopyable
{
public:
    using FilesMetadataPtr = std::shared_ptr<ObjectStorageQueueMetadata>;

    static ObjectStorageQueueMetadataFactory & instance();

    /// The key of a queue in the factory (and in the committing-SELECT lock registry): the keeper path,
    /// prefixed with the zookeeper profile name when it is not the default one. All tables of the path
    /// share the key, so it identifies the queue's processed pointer.
    static std::string makeMetadataKey(const std::string & zookeeper_name, const std::string & zookeeper_path);

    /// Get a metadata instance if exists, otherwise create a new one.
    /// Registers table in keeper in persistent node.
    FilesMetadataPtr getOrCreate(
        const std::string & zookeeper_name,
        const std::string & zookeeper_path,
        ObjectStorageQueueMetadataPtr metadata,
        const StorageID & storage_id,
        bool & created_new_metadata);

    /// Reduce ref count for the metadata instance.
    /// Metadata will be removed when ref count becomes zero.
    /// Unregisters table in keeper from persistent node.
    void remove(
        const std::string & zookeeper_name,
        const std::string & zookeeper_path,
        const StorageID & storage_id,
        bool is_drop,
        bool keep_data_in_keeper);

    std::unordered_map<std::string, FilesMetadataPtr> getAll();

    /// Whether a metadata object is still registered under `key` (the factory
    /// key as returned by `getAll`). Used to tell a concurrently dropped queue
    /// from genuinely broken metadata.
    bool isRegistered(const std::string & key);

private:
    struct MetadataWithRefCount
    {
        explicit MetadataWithRefCount(std::shared_ptr<ObjectStorageQueueMetadata> metadata_) : metadata(metadata_) {}
        std::shared_ptr<ObjectStorageQueueMetadata> metadata;
        std::unique_ptr<std::atomic<size_t>> ref_count = std::make_unique<std::atomic<size_t>>(0);
    };
    using MetadataByPath = std::unordered_map<std::string, MetadataWithRefCount>;

    MetadataByPath metadata_by_path;
    std::mutex mutex;
    LoggerPtr log = getLogger("QueueMetadataFactory");
};

}
