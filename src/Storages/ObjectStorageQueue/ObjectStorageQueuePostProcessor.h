#pragma once

#include <Common/logger_useful.h>
#include <Common/SecretString.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueTableMetadata.h>

#include <atomic>
#include <exception>
#include <mutex>

namespace DB
{

struct ObjectStorageQueueTableMetadata;

class ObjectStorageQueuePostProcessor : public WithContext
{
public:
    struct AfterProcessingSettings
    {
        UInt32 after_processing_retries{};
        String after_processing_move_uri;
        String after_processing_move_prefix;
        bool after_processing_move_preserve_path = false;
        bool after_processing_move_preserve_tags = false;
        String after_processing_move_access_key_id;
        SecretString after_processing_move_secret_access_key;
        String after_processing_move_connection_string;
        String after_processing_move_container;
        String after_processing_tag_key;
        String after_processing_tag_value;
        /// The URL selects one version (`?versionId=`), so the queue never reads a newer one at the key.
        bool url_selects_version = false;
    };

    /// `keeper_identity_` identifies the queue (shared by its replicas) that stamps and recognizes its
    /// own moves: the Keeper path, qualified by the Keeper name when it is not the default one.
    ObjectStorageQueuePostProcessor(
        ContextPtr context_,
        ObjectStorageType type_,
        ObjectStoragePtr object_storage_,
        const StorageID & storage_id_,
        ObjectStorageQueueAction after_processing_,
        AfterProcessingSettings settings_,
        String keeper_identity_);

    /// Like a move to another S3 bucket, a move to another Azure container must carry its own credentials.
    static void checkAzureMoveDestination(const String & move_connection_string, const String & move_container);

    /// A flattened move needs a write that refuses to overwrite, which GCS does not support.
    static void checkS3MoveDestination(
        const String & move_uri, const String & move_prefix, bool preserve_path, IObjectStorage & source_storage);

    /// Whether such a move goes to GCS. A table loaded from a stored definition skips `checkS3MoveDestination`,
    /// so `moveS3Objects` checks this again and leaves the sources in place instead of writing.
    static bool isFlattenedS3MoveToGCS(
        const String & move_uri, const String & move_prefix, bool preserve_path, IObjectStorage & source_storage);

    /// Apply post-processing to the objects. Can throw exceptions in case of misconfiguration.
    /// Storage errors are only logged, except `FILE_CHANGED_DURING_READ` / `S3_OBJECT_CHANGED_DURING_READ`: those are rethrown
    /// after the whole batch is handled, leaving the changed object in place, so the file is not committed as processed.
    void process(
        const StoredObjects & objects,
        UnorderedSetWithMemoryTracking<String> & failed_object_paths) const;

    /// Whether `process` threw because an object is no longer the generation that was ingested.
    static bool isChangedGeneration(int error_code);

private:
    /// The source generation a copy step consumed. `version_id` is set only when the copy was pinned
    /// to that generation, so pinning the delete to it cannot remove contents nothing copied.
    struct SourceGeneration
    {
        String version_id;
        String etag;
    };

    struct CopyResult
    {
        /// False when the destination is occupied by an object this queue did not put there.
        bool destination_is_ours = true;
        /// Defaulted so a designated initializer may name only the fields it cares about.
        SourceGeneration consumed = {};
    };

    enum class MoveResult : uint8_t
    {
        Moved,
        DestinationCollision,
    };

    /// The first object of a batch found to be no longer the ingested generation, remembered while
    /// the rest of the batch is handled so that `process` can rethrow it. Thread-safe.
    class ChangedGeneration
    {
    public:
        /// To be called from a `catch` block: remembers the exception being handled if it is one.
        void rememberIfCurrentExceptionIsOne();
        void rethrowIfAny() const;

    private:
        mutable std::mutex mutex;
        std::exception_ptr exception;
    };

    /// Apply the `after_processing` action to the objects, appending the objects it completed to `successful_objects`.
    void applyAfterProcessingAction(const StoredObjects & objects, StoredObjects & successful_objects) const;

    void doWithRetries(std::function<void()> action) const;
    MoveResult copyAndRemoveObject(const StoredObject & object, const std::function<CopyResult()> & copy_object) const;
    /// Removes the source only while it still holds the generation the copy consumed.
    void removeCopiedSource(const StoredObject & object, const SourceGeneration & consumed) const;
    void reportMoveCollision(const StoredObject & source, const StoredObject & destination) const;
    void reportSelfMove(const StoredObject & source) const;

    /// Add to the `after_processing` stage of the failures metric of the table.
    /// Must be called from a `catch` block: the error code is taken from the current exception.
    void countFailedObjects(size_t count) const;

    /// Move processed objects to another prefix. Each of the three rethrows the first
    /// `FILE_CHANGED_DURING_READ` / `S3_OBJECT_CHANGED_DURING_READ` once the whole batch is handled (see `process`).
    void moveWithinBucket(
        const StoredObjects & objects,
        const String & move_prefix,
        bool preserve_path,
        StoredObjects & successful_objects,
        std::atomic<size_t> & counted_failed_objects) const;
    /// Deletes each object that has a read version by that version and returns the others, left to the `ETag` delete.
    /// The first failed version delete goes to `versioned_error`, so the others are still handled.
    StoredObjects deleteVersionedS3Objects(
        const StoredObjects & objects, StoredObjects & successful_objects, std::exception_ptr & versioned_error) const;

    /// Move processed S3 objects, possibly to another S3 storage
    void moveS3Objects(const StoredObjects & objects, StoredObjects & successful_objects, std::atomic<size_t> & counted_failed_objects) const;
    /// Move processed Azure blobs, possibly to another Azure storage
    void moveAzureBlobs(const StoredObjects & objects, StoredObjects & successful_objects, std::atomic<size_t> & counted_failed_objects) const;

    ObjectStorageType type;
    const ObjectStoragePtr object_storage;
    /// The table that owns the processed objects, used for the labels of the metrics.
    const StorageID storage_id;
    const ObjectStorageQueueAction after_processing;
    const AfterProcessingSettings settings;
    const String keeper_identity;

    LoggerPtr log;
};

}
