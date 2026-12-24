#pragma once

#include <Interpreters/ObjectStorageQueueLog.h>
#include <Processors/ISource.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueuePostProcessor.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSettings.h>
#include <base/defines.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <map>


namespace Poco { class Logger; }

namespace DB
{

class IStreamingStorage;
struct ObjectMetadata;

/// Whether `after_processing` acts on the exact ingested generation (`ETag`) of every file, so the read is pinned to it
/// independently of `s3_validate_etag_on_read`; otherwise a newer generation would be moved or deleted by path unread.
bool afterProcessingNeedsIngestedGeneration(ObjectStorageType storage_type, ObjectStorageQueueAction after_processing);

/// Pins the read of `object_info` to the generation (`etag`) reported by the listing, not a later `HEAD`, so the read and the
/// post-processing see the same generation. Returns `false` if the listing has no `ETag`; the file must then be refused.
bool useIngestedGenerationOfTheListedObject(RelativePathWithMetadata & object_info);

class ObjectStorageQueueSource final : public ISource, WithContext
{
public:
    using Storage = StorageObjectStorage;
    using Source = StorageObjectStorageSource;
    using BucketHolder = ObjectStorageQueueOrderedFileMetadata::BucketHolder;
    using BucketHolderPtr = ObjectStorageQueueOrderedFileMetadata::BucketHolderPtr;
    using BucketHolders = std::vector<BucketHolderPtr>;
    using FileMetadataPtr = ObjectStorageQueueMetadata::FileMetadataPtr;
    using PartitionLastProcessedFileInfoMap = ObjectStorageQueueIFileMetadata::PartitionLastProcessedFileInfoMap;
    using LastProcessedFileInfoMapPtr = ObjectStorageQueueIFileMetadata::LastProcessedFileInfoMapPtr;

    struct ObjectStorageQueueObjectInfo : public ObjectInfo
    {
        ObjectStorageQueueObjectInfo(
            const ObjectInfo & object_info,
            FileMetadataPtr file_metadata_);

        FileMetadataPtr file_metadata;

        [[nodiscard]] std::shared_ptr<ObjectInfo> clone() const override { return std::make_shared<ObjectStorageQueueObjectInfo>(*this); }
    };

    class FileIterator : public IObjectIterator, private WithContext
    {
    public:
        FileIterator(
            std::shared_ptr<ObjectStorageQueueMetadata> metadata_,
            ObjectStoragePtr object_storage_,
            StorageObjectStorageConfigurationPtr configuration_,
            const StorageID & storage_id_,
            size_t list_objects_batch_size_,
            const ActionsDAG::Node * predicate_,
            const NamesAndTypesList & virtual_columns_,
            const NamesAndTypesList & hive_partition_columns_to_read_from_file_path_,
            ContextPtr context_,
            LoggerPtr logger_,
            bool enable_hash_ring_filtering_,
            bool file_deletion_on_processed_enabled_,
            std::atomic<bool> & shutdown_called_);

        ~FileIterator() override;

        bool isFinished();

        ObjectInfoPtr next(size_t processor) override;

        size_t estimatedKeysCount() override;

        /// If the key was taken from iterator via next() call,
        /// we might later want to return it back for retrying.
        void returnForRetry(ObjectInfoPtr object_info, FileMetadataPtr file_metadata);

        /// Release hold buckets.
        /// In fact, they could be released in destructors of BucketHolder,
        /// but we anyway try to release them explicitly,
        /// because we want to be able to rethrow exceptions if they might happen.
        /// Only the holders of the given `processors` are released: with `parallel_inserts`
        /// each streaming task has its own processors and commits independently, so a task
        /// must not release the buckets of another task whose insert may still be running.
        void releaseFinishedBuckets(const std::vector<size_t> & processors);

        /// Refresh bucket locks which were not refreshed for more than a quarter of
        /// the TTL, after which the cleanup removes them as abandoned (the TTL is
        /// meant to remove locks of dead servers).
        void refreshExpiringBucketLocks();

        /// Stop the iterator, so that the next streaming cycle lists the files again.
        void invalidate() { iterator_invalidated = true; }

        bool useBucketsForProcessing() const { return use_buckets_for_processing; }

        /// Finish the iterator, so the next batch lists the files again.
        void invalidate() { iterator_invalidated = true; }

    private:
        using Bucket = ObjectStorageQueueMetadata::Bucket;
        using Processor = ObjectStorageQueueMetadata::Processor;

        const std::shared_ptr<ObjectStorageQueueMetadata> metadata;
        const ObjectStoragePtr object_storage;
        const StorageObjectStorageConfigurationPtr configuration;
        const NamesAndTypesList virtual_columns;
        const NamesAndTypesList hive_partition_columns_to_read_from_file_path;
        const bool file_deletion_on_processed_enabled;
        const ObjectStorageQueueMode mode;
        const bool enable_hash_ring_filtering;
        const StorageID storage_id;
        const bool use_buckets_for_processing;
        const size_t buckets_num = 0;

        ObjectStorageIteratorPtr object_storage_iterator;
        std::unique_ptr<re2::RE2> matcher;
        ExpressionActionsPtr filter_expr;
        bool recursive{false};

        ObjectInfos object_infos TSA_GUARDED_BY(next_mutex);
        std::vector<FileMetadataPtr> file_metadatas;
        bool is_finished = false;
        std::mutex next_mutex;
        size_t index = 0;

        std::pair<ObjectInfoPtr, FileMetadataPtr> next();
        void filterProcessableFiles(ObjectInfos & objects);
        void filterOutProcessedAndFailed(ObjectInfos & objects);

        std::atomic<bool> & shutdown_called;
        std::mutex mutex;
        LoggerPtr log;

        struct BucketInfo
        {
            std::deque<std::pair<ObjectInfoPtr, FileMetadataPtr>> keys;
            std::optional<size_t> processor;
        };
        /// A cache of keys which were iterated via glob_iterator, but not taken for processing.
        std::unordered_map<Bucket, std::unique_ptr<BucketInfo>> keys_cache_per_bucket TSA_GUARDED_BY(mutex);

        /// We store a vector of holders, because we cannot release them until processed files are committed.
        std::unordered_map<size_t, std::shared_ptr<BucketHolders>> bucket_holders TSA_GUARDED_BY(mutex);

        /// Is glob_iterator finished?
        std::atomic_bool iterator_finished = false;

        /// Set when a bucket lock refresh or release fails (e.g. lost ownership), or by `invalidate`:
        /// next() stops returning keys, isFinished returns true.
        std::atomic_bool iterator_invalidated = false;

        bool is_path_with_hive_partitioning = false;

        /// Only for processing without buckets.
        std::deque<std::pair<ObjectInfoPtr, FileMetadataPtr>> objects_to_retry TSA_GUARDED_BY(mutex);

        struct NextKeyFromBucket
        {
            ObjectInfoPtr object_info;
            FileMetadataPtr file_metadata;
            ObjectStorageQueueOrderedFileMetadata::BucketInfoPtr bucket_info;
        };
        NextKeyFromBucket getNextKeyFromAcquiredBucket(size_t processor) TSA_REQUIRES(mutex);
        std::string bucketHoldersToString() const TSA_REQUIRES(mutex);

        BucketHolderPtr tryAcquireBucket(
            size_t bucket,
            BucketInfo & bucket_info,
            BucketHolders & acquired_buckets,
            size_t processor) const TSA_REQUIRES(mutex);
    };

    struct CommitSettings
    {
        size_t max_processed_files_before_commit;
        size_t max_processed_rows_before_commit;
        size_t max_processed_bytes_before_commit;
        size_t max_processing_time_sec_before_commit;
    };

    struct ProcessingProgress
    {
        /// Counted only when `max_processed_files_before_commit` is set, to enforce that limit.
        std::atomic<size_t> processed_files = 0;
        /// The number of files taken for processing (including the ones which failed to read),
        /// counted regardless of the commit limits.
        std::atomic<size_t> acquired_files = 0;
        std::atomic<size_t> processed_rows = 0;
        std::atomic<size_t> processed_bytes = 0;
        Stopwatch elapsed_time{CLOCK_MONOTONIC_COARSE};
    };
    using ProcessingProgressPtr = std::shared_ptr<ProcessingProgress>;
    using AfterProcessingSettings = ObjectStorageQueuePostProcessor::AfterProcessingSettings;

    ObjectStorageQueueSource(
        String name_,
        size_t processor_id_,
        std::shared_ptr<FileIterator> file_iterator_,
        StorageObjectStorageConfigurationPtr configuration_,
        ObjectStoragePtr object_storage_,
        ProcessingProgressPtr progress_,
        const ReadFromFormatInfo & read_from_format_info_,
        const std::optional<FormatSettings> & format_settings_,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        const CommitSettings & commit_settings_,
        const AfterProcessingSettings & after_processing_settings_,
        ObjectStorageQueueAction after_processing_,
        std::shared_ptr<ObjectStorageQueueMetadata> files_metadata_,
        ContextPtr context_,
        size_t max_block_size_,
        const std::atomic<bool> & shutdown_called_,
        const std::atomic<bool> & table_is_being_dropped_,
        std::shared_ptr<ObjectStorageQueueLog> system_queue_log_,
        const StorageID & storage_id_,
        LoggerPtr log_,
        bool commit_once_processed_,
        bool is_direct_select_,
        bool is_deduplication_v2_,
        IStreamingStorage & streaming_storage_);

    static Block getHeader(Block sample_block, const NamesAndTypes & requested_virtual_columns);

    String getName() const override;

    Chunk generate() override;

    void onFinish() override;

    /// Commit files after insertion into storage finished.
    /// `success` defines whether insertion was successful or not.
    void prepareCommitRequests(
        Coordination::Requests & requests,
        bool insert_succeeded,
        StoredObjects & successful_files,
        PartitionLastProcessedFileInfoMap & file_map,
        LastProcessedFileInfoMapPtr created_nodes = nullptr,
        const std::string & exception_message = {},
        int error_code = 0,
        const std::map<size_t, String> & reread_paths_per_bucket = {});

    /// Ordered mode: the lowest path per bucket of this source's files that are read again because their generation was rewritten.
    void collectRereadPaths(std::map<size_t, String> & reread_paths_per_bucket) const;

    static void preparePartitionProcessedRequests(
        Coordination::Requests & requests,
        const PartitionLastProcessedFileInfoMap & last_processed_file_per_partition);

    /// Mark all processed files' metadata so that their destructors check ownership
    /// before removing the processing node (rather than asserting).
    /// Called when a commit may have succeeded in ZK but the connection was lost before
    /// we received the response ("failed after operation").
    void setUncertainCommit();

    /// Exclusive mode only: releases the files of a batch whose post-processing found a changed generation.
    void releaseAfterChangedGeneration(const std::string & exception_message);

    /// `after_processing` as it was when the batch started, used for every file of the batch.
    ObjectStorageQueueAction getAfterProcessing() const { return after_processing; }
    /// The settings the action of this batch was captured with.
    const AfterProcessingSettings & getAfterProcessingSettings() const { return after_processing_settings; }

    void invalidateFileIterator() { file_iterator->invalidate(); }

    /// Whether some file was taken from the iterator, was not committed as processed and can be retried.
    bool hasFilesForRetry(bool insert_succeeded) const;

    /// Do some work after Processed/Failed files were successfully committed to keeper.
    void finalizeCommit(
        bool insert_succeeded,
        UInt64 commit_id,
        time_t commit_time,
        time_t transaction_start_time_,
        const std::string & exception_message = {},
        const UnorderedSetWithMemoryTracking<String> & post_processing_failed_paths = {});

private:
    Chunk generateImpl();
    /// Log to system.s3(azure)_queue_log.
    void appendLogElement(
        const FileMetadataPtr & file_metadata_,
        bool processed,
        UInt64 commit_id,
        time_t commit_time,
        time_t transaction_start_time_);
    /// Commit processed files.
    /// This method is only used for SELECT query, not for streaming to materialized views.
    /// Which is defined by passing a flag commit_once_processed.
    void commit(bool insert_succeeded, const std::string & exception_message = {}, int error_code = 0);

    const String name;
    const size_t processor_id;
    const std::shared_ptr<FileIterator> file_iterator;
    const StorageObjectStorageConfigurationPtr configuration;
    const ObjectStoragePtr object_storage;
    const ProcessingProgressPtr progress;
    ReadFromFormatInfo read_from_format_info;
    const std::optional<FormatSettings> format_settings;
    FormatParserSharedResourcesPtr parser_shared_resources;
    const CommitSettings commit_settings;
    const AfterProcessingSettings after_processing_settings;
    const ObjectStorageQueueAction after_processing;
    const std::shared_ptr<ObjectStorageQueueMetadata> files_metadata;
    const size_t max_block_size;
    const ObjectStorageQueueMode mode;

    const std::atomic<bool> & shutdown_called;
    const std::atomic<bool> & table_is_being_dropped;
    const std::shared_ptr<ObjectStorageQueueLog> system_queue_log;
    const StorageID storage_id;
    const bool commit_once_processed;
    const bool is_direct_select;
    IStreamingStorage & streaming_storage;
    const UInt64 cancel_epoch;
    /// The insert pipeline's deduplication mode controls both chunk tokens and mid-file cancellation.
    const bool is_deduplication_v2;
    time_t transaction_start_time;

    LoggerPtr log;

    enum class FileState
    {
        Processing,
        ErrorOnRead,
        Cancelled,
        Processed,
    };
    struct ProcessedFile
    {
        explicit ProcessedFile(FileMetadataPtr metadata_)
            : state(FileState::Processing), metadata(metadata_) {}

        FileState state;
        FileMetadataPtr metadata;
        std::string exception_during_read;
        int exception_during_read_code = 0;
        /// The object's own last-modified time, if object storage reported one.
        /// Used to update the "newest object committed" pipeline-lag watermark.
        time_t last_modified = 0;
        /// The generation (size and `ETag`) the reader was opened on; `after_processing` is pinned to exactly it.
        uint64_t bytes_size = StoredObject::UnknownSize;
        String etag;
        /// S3 object version ID if known from read/listing.
        String version_id;
    };
    std::vector<ProcessedFile> processed_files;
    /// `createReader` failed and the file which it took from the iterator, if any, is not in `processed_files`.
    bool failed_without_file = false;
    Source::ReaderHolder reader;

    /// The generation whose tags were attached as `_tags` to the rows of the file being read. The tags of a read that
    /// does not know its version in advance are fetched before the read reports it, so they are checked afterwards.
    struct TagsGeneration
    {
        String etag;
        String version_id;
    };
    std::optional<TagsGeneration> tags_generation;

    /// The file is reset without charging a retry, so its new generation is read again from the start.
    static bool isRereadAfterRewrite(const ProcessedFile & file);
};

}
