#pragma once

#include <atomic>
#include <future>
#include <mutex>
#include <optional>
#include <unordered_set>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <IO/Archives/ArchiveEntryPositions.h>
#include <IO/Archives/IArchiveReader.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/RowsToReadTotal.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/FileCache/FileCacheKey.h>

namespace DB
{

class SchemaCache;

FileCacheKey getObjectStorageFileCacheKey(const IObjectStorage & object_storage, const String & path, const String & content_token);

struct LazyObjectStorageFileRegistry;
using LazyObjectStorageFileRegistryPtr = std::shared_ptr<LazyObjectStorageFileRegistry>;
class QueryStatus;

/// The query condition cache key of a TopN (`ORDER BY ... LIMIT n`) read. Which row groups of a file
/// the TopN filter lets through depends on the running threshold, which is established from the rows
/// of *every* file the query reads, so the key covers the TopK plan, the predicate and the set of files
/// (see `ReadFromObjectStorageStep::makeTopKQueryConditionCacheKey`). For a data lake, the snapshot
/// identifies the set of files, as the data files are never modified in place. For plain object
/// storage, the key covers the ETags of all objects, which are known only once they are listed, see
/// `ObjectIteratorListingAllForTopKQueryConditionCache`.
struct ObjectStorageTopKQueryConditionCacheKey
{
    /// Unset while the objects are not listed yet, and if they turn out not to be suitable for the key.
    /// It is assigned before the iterator returns the first object, so a source reading it after having
    /// received an object sees its final value.
    std::optional<UInt64> condition_hash;
    /// The hash of the TopK plan and the predicate, to which the hash of the set of files is added.
    UInt64 condition_hash_without_files = 0;
    /// A printable description of the key for `system.query_condition_cache`.
    String condition;
    /// The filter info to read a file that uses the key with: the one of the query, but with
    /// `FormatTopKFilterInfo::track_row_group_best_values`.
    FormatFilterInfoPtr format_filter_info_tracking_best_values;
};
using ObjectStorageTopKQueryConditionCacheKeyPtr = std::shared_ptr<const ObjectStorageTopKQueryConditionCacheKey>;

/// Plain object storage: lists all objects of the query before returning the first one, to make the
/// TopK query condition cache key from their ETags (see `ObjectStorageTopKQueryConditionCacheKey`).
/// The objects are listed on the first call of `next`, which happens when the pipeline already runs:
/// some iterators apply a `_path` / `_file` filter only then. A TopN read reads all objects anyway, so
/// listing them first costs no extra requests.
class ObjectIteratorListingAllForTopKQueryConditionCache : public IObjectIterator
{
public:
    /// `query_status_` (if any) is checked between the objects listed ahead, as each of them may take a request.
    ObjectIteratorListingAllForTopKQueryConditionCache(
        ObjectIterator iterator_,
        std::shared_ptr<ObjectStorageTopKQueryConditionCacheKey> key_,
        std::shared_ptr<QueryStatus> query_status_);

    ObjectInfoPtr next(size_t processor) override;
    size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }
    std::optional<UInt64> getSnapshotVersion() const override { return iterator->getSnapshotVersion(); }

    void setEmitProfileEvents(bool value) override
    {
        emit_profile_events = value;
        iterator->setEmitProfileEvents(value);
    }

    /// No `requestScanTotals`: this iterator is put over one that was already asked (or not).
    [[nodiscard]] std::optional<ObjectIteratorScanTotals> takeScanTotals() override { return iterator->takeScanTotals(); }

    /// With more objects, the key is not made, so as not to keep all of them in memory.
    static constexpr size_t MAX_OBJECTS = 100000;

private:
    void listObjects(size_t processor);

    const ObjectIterator iterator;
    const std::shared_ptr<ObjectStorageTopKQueryConditionCacheKey> key;
    const std::shared_ptr<QueryStatus> query_status;

    std::once_flag listed;
    std::exception_ptr listing_exception;
    ObjectInfos objects;
    /// Whether `objects` are all objects of the query. Otherwise the rest comes from `iterator`.
    bool listed_all = false;
    std::atomic<size_t> index = 0;
};

/// The state shared by the sources that read the buckets of one object, see `DeferredObjectSplit`.
struct SplitObjectReadState
{
    explicit SplitObjectReadState(size_t num_buckets_) : num_buckets(num_buckets_) {}

    const size_t num_buckets;

    /// The buckets that the sources are done with: read to the end, or skipped without reading.
    /// The object counts as finished with the last of them, see `StorageObjectStorageSource::addFinishedObjectBytes`.
    std::atomic<size_t> buckets_finished{0};

    std::mutex mutex;
    /// The query condition cache entry describes the whole object, so it is written only after all buckets are read.
    bool can_write_query_condition_cache TSA_GUARDED_BY(mutex) = true;
    size_t total_row_groups TSA_GUARDED_BY(mutex) = 0;
    std::unordered_set<size_t> matched_row_groups TSA_GUARDED_BY(mutex);
    size_t buckets_read TSA_GUARDED_BY(mutex) = 0;
};

class StorageObjectStorageSource final : public ISource
{
    friend class ObjectStorageQueueSource;

public:
    class ReadTaskIterator;
    class GlobIterator;
    class KeysIterator;
    class ArchiveIterator;

    /// The readers that the sources of one iterator create ahead, see `createReaderAhead`.
    struct ReadersAhead;
    using ReadersAheadPtr = std::shared_ptr<ReadersAhead>;

    StorageObjectStorageSource(
        const StorageID & storage_id_,
        String name_,
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration,
        StorageSnapshotPtr storage_snapshot_,
        const ReadFromFormatInfo & info,
        const std::optional<FormatSettings> & format_settings_,
        ContextPtr context_,
        UInt64 max_block_size_,
        std::shared_ptr<IObjectIterator> file_iterator_,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        FormatFilterInfoPtr format_filter_info_,
        bool need_only_count_,
        bool count_in_one_chunk_ = false,
        LazyObjectStorageFileRegistryPtr lazy_row_index_registry_ = nullptr,
        ObjectStorageTopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key_ = nullptr,
        /// When set, the reader pool is shared with the other sources of this read instead of
        /// private to this one. A shared pool must outlive every source using it.
        std::shared_ptr<ThreadPool> shared_create_reader_pool_ = nullptr,
        /// When set, the source shares the readers that it creates ahead with the other sources
        /// that have it, which take the files of the same iterator, see `createReaderAhead`.
        ReadersAheadPtr readers_ahead_ = nullptr,
        /// Unset if the sources don't take all objects of the read, or the total comes from the metadata of a data lake.
        RowsToReadTotalPtr rows_to_read_total_ = nullptr);

    ~StorageObjectStorageSource() override;

    String getName() const override { return name; }

    Chunk generate() override;

    void onFinish() override;

    /// The source of the lazy branch of lazy materialization reads the rows already selected by the main branch,
    /// and a partial result still needs them, so such a source must not stop on `CancelReason::PartialResult`.
    void keepReadingOnPartialResult() { keep_reading_on_partial_result = true; }

    void cancel(CancelReason reason) noexcept override;
    using ISource::cancel;

    static std::shared_ptr<IObjectIterator> createFileIterator(
        StorageObjectStorageConfigurationPtr configuration,
        const StorageObjectStorageQuerySettings & query_settings,
        ObjectStoragePtr object_storage,
        StorageMetadataPtr storage_metadata,
        bool distributed_processing,
        const ContextPtr & local_context,
        const ActionsDAG::Node * predicate,
        const ActionsDAG * filter_actions_dag,
        const NamesAndTypesList & virtual_columns,
        const NamesAndTypesList & hive_columns,
        ObjectInfos * read_keys,
        std::function<void(FileProgress)> file_progress_callback = {},
        bool ignore_archive_globs = false,
        bool skip_object_metadata = false,
        bool with_tags = false,
        const std::optional<FormatSettings> & format_settings = std::nullopt);

    /// For a data lake configuration, returns the metadata with `datalake_table_state` set: the given
    /// one if it already has the state, otherwise a copy with the current snapshot of the table.
    static StorageMetadataPtr ensureDataLakeTableState(
        const StorageObjectStorageConfiguration & configuration, StorageMetadataPtr storage_metadata, const ContextPtr & local_context);

    static std::string getUniqueStoragePathIdentifier(
        const StorageObjectStorageConfiguration & configuration, const ObjectInfo & object_info, bool include_connection_info = true);

    static std::string getUniqueStoragePathIdentifier(
        const StorageObjectStorageConfiguration & configuration,
        const ObjectInfoPtr & object_info,
        const ObjectStoragePtr & object_storage,
        bool include_connection_info = true);

    static std::optional<ObjectMetadata> tryMakeObjectMetadataFromTableRecords(
        const StorageObjectStorageConfiguration & configuration,
        const ObjectInfo & object_info,
        const ObjectStoragePtr & object_storage,
        const StorageID & storage_id);

    /// `storage_to_use` is the storage the object is read from, `object_storage` is the table's own one.
    static std::optional<ObjectMetadata> tryMakeObjectMetadataFromTableRecords(
        const StorageObjectStorageConfiguration & configuration,
        const ObjectStoragePtr & object_storage,
        const ObjectStoragePtr & storage_to_use,
        const StorageID & storage_id,
        std::optional<size_t> size_from_table,
        const String & file_format);

    /// Compose the Query Condition Cache key (`part_name`) for an object, or return nullopt when the
    /// object cannot be safely cached and caching must be skipped (fail-close). Exposed for testing:
    /// the safety-critical contract is that a weak etag (e.g. HDFS) never keys the cache.
    static std::optional<String> makeQueryConditionCacheKey(
        const StorageObjectStorageConfiguration & configuration,
        const ObjectInfoPtr & object_info,
        const ObjectStoragePtr & object_storage,
        const UUID & table_uuid);
    /// The key for a table with a UUID, from the path of the object within its storage.
    static std::optional<String> makeQueryConditionCacheKey(
        const ObjectInfo & object_info, const ObjectStoragePtr & object_storage, bool is_data_lake);
    static std::optional<String> makeQueryConditionCacheKey(const String & identifier, const ObjectInfo & object_info, bool is_data_lake);

    static UUID getQueryConditionCacheTableId(
        const StorageID & storage_id,
        const StorageObjectStorageConfiguration & configuration,
        const StorageSnapshotPtr & storage_snapshot,
        const FormatFilterInfo & format_filter_info,
        const std::optional<FormatSettings> & format_settings);

protected:
    StorageID storage_id;
    const String name;
    ObjectStoragePtr object_storage;
    const StorageObjectStorageConfigurationPtr configuration;
    StorageSnapshotPtr storage_snapshot;
    const ContextPtr read_context;
    const std::optional<FormatSettings> format_settings;
    const UInt64 max_block_size;
    const bool need_only_count;
    const bool count_in_one_chunk;
    bool keep_reading_on_partial_result = false;
    FormatParserSharedResourcesPtr parser_shared_resources;
    FormatFilterInfoPtr format_filter_info;
    /// The `table_id` of the query condition cache entries (see `QueryConditionCache::getTableIdForFileEntries`).
    UUID query_condition_cache_table_id = UUIDHelpers::Nil;
    ObjectStorageTopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key;

    /// A file read by a TopN read, whose query condition cache entry is written only when the source
    /// is destroyed: the row groups without a row of the result are known only once the threshold is
    /// final, and while the file is read, its rows may still wait for the sorting transforms.
    struct PendingTopKQueryConditionCacheEntry
    {
        String cache_file_key;
        size_t total_row_groups = 0;
        RowGroupIndices matched_row_groups;
        /// The best value of the sort column in each matched row group, see `IInputFormat::getTopKBestValuesOfBuckets`.
        VectorWithMemoryTracking<std::pair<size_t, Field>> best_values;
    };
    std::vector<PendingTopKQueryConditionCacheEntry> pending_top_k_query_condition_cache_entries;

    ReadFromFormatInfo read_from_format_info;
    const std::shared_ptr<ThreadPool> create_reader_pool;
    /// A shared pool is owned elsewhere, so this source must not wait on it in its destructor.
    const bool owns_create_reader_pool;

    std::shared_ptr<IObjectIterator> file_iterator;
    SchemaCache & schema_cache;
    bool initialized = false;
    size_t total_rows_in_file = 0;
    size_t total_files_read = 0;
    LoggerPtr log = getLogger("StorageObjectStorageSource");

    struct ReaderHolder : private boost::noncopyable
    {
    public:
        ReaderHolder(
            ObjectInfoPtr object_info_,
            std::unique_ptr<ReadBuffer> read_buf_,
            std::shared_ptr<ISource> source_,
            std::unique_ptr<QueryPipeline> pipeline_,
            std::unique_ptr<PullingPipelineExecutor> reader_,
            std::optional<size_t> num_rows_from_cache_);
        /// Reads `input_format` directly, without a pipeline.
        ReaderHolder(ObjectInfoPtr object_info_, InputFormatPtr input_format_, NamesAndTypesList columns_to_extract_);

        ReaderHolder() = default;
        ReaderHolder(ReaderHolder && other) noexcept { *this = std::move(other); }
        ReaderHolder & operator=(ReaderHolder && other) noexcept;

        explicit operator bool() const { return reader != nullptr || source != nullptr; }
        bool pull(Chunk & chunk);
        void cancel();

        [[nodiscard]] ObjectInfoPtr getObjectInfo() const { return object_info; }

        /// Whether the file is read as a whole (not as a bucket the iterator split it into), so it may
        /// consult and populate `top_k_query_condition_cache_key`.
        bool use_top_k_query_condition_cache_key = false;
        /// Whether the entries under `top_k_query_condition_cache_key` made the file skip row groups that
        /// the entries of the predicate alone did not.
        bool skipped_row_groups_by_top_k_entry = false;
        [[nodiscard]] const IInputFormat * getInputFormat() const { return dynamic_cast<const IInputFormat *>(source.get()); }
        [[nodiscard]] ReadBuffer * readBuffer() const { return read_buf.get(); }
        /// The rows that the reader will read, if known. A format knows them after the first `pull`, which reads the metadata.
        [[nodiscard]] std::optional<size_t> getApproxTotalRowsToRead() const;

    private:
        ObjectInfoPtr object_info;
        std::unique_ptr<ReadBuffer> read_buf;
        std::shared_ptr<ISource> source;
        std::unique_ptr<QueryPipeline> pipeline;
        std::unique_ptr<PullingPipelineExecutor> reader;
        NamesAndTypesList columns_to_extract;
        /// Set if the rows are only counted, and their number comes from the cache.
        std::optional<size_t> num_rows_from_cache;
    };

public:
    struct ReadersAhead
    {
        struct Entry
        {
            /// Gets its value when the task that creates the reader is scheduled: the future of that task,
            /// or the exception if the task could not be scheduled.
            /// So a place in `readers` can be made under `mutex`, and the task scheduled without it.
            std::future<std::future<ReaderHolder>> reader;
            const StorageObjectStorageSource * creator = nullptr;
        };

        std::mutex mutex;
        /// In the order of creation.
        DequeWithMemoryTracking<Entry> readers TSA_GUARDED_BY(mutex);
        /// The size of `readers`: changed under `mutex`, read without it.
        std::atomic<size_t> num_readers{0};
        /// The number of sources that have a reader: changed under `mutex`, read without it.
        std::atomic<size_t> sources_reading{0};
        /// The iterator has no more files.
        std::atomic<bool> no_more_files{false};
    };

protected:
    ReaderHolder reader;
    ThreadPoolCallbackRunnerUnsafe<ReaderHolder> create_reader_scheduler;
    /// Private to the source if none was given to it.
    const ReadersAheadPtr readers_ahead;
    const RowsToReadTotalPtr rows_to_read_total;
    RowsToReadCounter rows_to_read_counter;
    /// Whether the source is counted in `ReadersAhead::sources_reading`.
    bool is_counted_as_reading = false;
    /// A task of this source is creating a reader ahead. Set by the source, unset by the task.
    std::atomic<bool> is_creating_reader_ahead{false};
    /// A reader may be created ahead by a task of the source while the source creates another one itself.
    std::mutex create_reader_mutex;

    /// Lazy materialization: when set, a `__global_row_index` column is appended to every chunk
    /// (the header must contain it), and every file is registered in the registry so that the
    /// lazy branch can find it by index. See LazilyReadFromObjectStorage.
    LazyObjectStorageFileRegistryPtr lazy_row_index_registry;
    /// The registry index of the file the current `reader` reads. Assigned on the first chunk.
    std::optional<UInt64> current_file_index;

    /// Recreate ReadBuffer and Pipeline for each file.
    static ReaderHolder createReader(
        size_t processor,
        const StorageID & storage_id,
        const UUID & query_condition_cache_table_id,
        const std::shared_ptr<IObjectIterator> & file_iterator,
        const StorageObjectStorageConfigurationPtr & configuration,
        const ObjectStoragePtr & object_storage,
        ReadFromFormatInfo & read_from_format_info,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context_,
        SchemaCache * schema_cache,
        const LoggerPtr & log,
        size_t max_block_size,
        FormatParserSharedResourcesPtr parser_shared_resources,
        FormatFilterInfoPtr format_filter_info,
        bool need_only_count,
        bool count_in_one_chunk = false,
        ObjectStorageTopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key = nullptr,
        bool prefetch_input_format = false);

    ReaderHolder createReader(bool prefetch_input_format = false);

    /// Writes `pending_top_k_query_condition_cache_entries` to the query condition cache.
    void writePendingTopKQueryConditionCacheEntries();

    std::future<ReaderHolder> createReaderAsync();

    /// Adds the matching row groups of a split object's bucket; the source finishing the last bucket writes the cache entry.
    void finishReadingSplitObjectBucket(
        const ObjectInfo & object_info, const IInputFormat & input_format, const std::optional<String> & query_condition_cache_key);

    /// While the sources read their files, the readers of the next files are created ahead: such a reader
    /// takes its file from the iterator, opens it and starts to read it. It does not belong to the source
    /// that created it: the sources of one iterator share these readers, and the source that needs a reader
    /// first takes the one that was created first. So a file that was taken from the iterator ahead is read
    /// by the source that is free first, which may be one that started late and found no file in the
    /// iterator, and not by the source that took it, after its own file. Otherwise, if the files are fewer
    /// than twice the sources, the sources that start first read two files each while the others read
    /// nothing, and the longest of these pairs sets the time of the query.
    ///
    /// There are at most as many of these readers as there are sources with a reader, as if every source
    /// had the reader of its own next file, and a source creates one at a time.
    void createReaderAhead();
    /// Takes the first of the readers created ahead that has a file. Waits for it to be created.
    /// Returns an empty holder if there is none.
    ReaderHolder takeReaderCreatedAhead();
    /// The reader of the next file for this source: one of the readers created ahead, or a new one.
    /// A source that starts creates a new one first, so that the readers created ahead are left to
    /// the sources that have read their files. Returns an empty holder if there are no more files.
    /// Tells `rows_to_read_counter` about the file.
    ReaderHolder takeNextReader(bool created_ahead_first);
    /// Takes away the readers that this source created ahead and nobody took. Waits for them to be created.
    void removeReadersCreatedAhead();
    /// The source has a reader / is not going to read anymore, see `ReadersAhead::sources_reading`.
    void startReading();
    void stopReading();

    void addNumRowsToCache(const ObjectInfoPtr & object_info, size_t num_rows);
    /// Add the number of rows of the object recorded in the table metadata (e.g. `record_count` of an
    /// Iceberg data file) to the total number of rows to read, so that the progress of the query is known.
    void addTotalRowsApproxFromMetadata(const ObjectInfo & object_info);
    /// Add the totals of the whole scan to the totals of the query when `file_iterator` gets to know them
    /// (see `IObjectIterator::requestScanTotals`). The sources of a read share the iterator, and only one of
    /// them gets the totals.
    void addScanTotalsFromIterator();
    /// Count the size of an object the source is done with (read to the end, or skipped without reading)
    /// in `ObjectStorageFinishedObjectsBytes`, the counterpart of the total number of bytes to read.
    static void addFinishedObjectBytes(const ObjectInfo & object_info);
    void lazyInitialize();
};

class StorageObjectStorageSource::ReadTaskIterator : public IObjectIterator, private WithContext
{
public:
    ReadTaskIterator(
        const ClusterFunctionReadTaskCallback & callback_,
        size_t max_threads_count,
        bool is_archive_,
        ObjectStoragePtr object_storage_,
        const std::string & table_location_,
        ContextPtr context_,
        bool list_archive_only_ = false);

    ObjectInfoPtr next(size_t) override;

    size_t estimatedKeysCount() override { return buffer.size(); }

private:
    ObjectInfoPtr createObjectInfoInArchive(
        const std::string & path_to_archive,
        const std::string & path_in_archive,
        std::optional<size_t> read_source_index,
        std::optional<size_t> archive_entry_index,
        std::optional<size_t> listed_archive_size);

    void resolveObjectStorageIfNeeded(const ObjectInfoPtr & object);

    ClusterFunctionReadTaskCallback callback;
    ObjectInfos buffer;
    std::atomic_size_t index = 0;
    bool is_archive;
    const bool list_archive_only;
    ObjectStoragePtr object_storage;
    std::string table_location;
#if USE_AVRO
    ExternalStorageCache external_storages;
#endif
    /// path_to_archive -> archive reader.
    std::unordered_map<std::string, std::shared_ptr<IArchiveReader>> archive_readers;
    std::mutex archive_readers_mutex;
    LoggerPtr log = getLogger("ReadTaskIterator");
};

class StorageObjectStorageSource::GlobIterator : public IObjectIterator, WithContext
{
public:
    GlobIterator(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        const ActionsDAG::Node * predicate,
        const NamesAndTypesList & virtual_columns_,
        const NamesAndTypesList & hive_columns_,
        ContextPtr context_,
        ObjectInfos * read_keys_,
        size_t list_object_keys_size,
        size_t list_object_parallelism,
        bool throw_on_zero_files_match_,
        bool skip_hidden_files_,
        bool with_tags,
        std::function<void(FileProgress)> file_progress_callback_ = {},
        const std::optional<FormatSettings> & format_settings_ = std::nullopt);

    ~GlobIterator() override = default;

    ObjectInfoPtr next(size_t processor) override;

    size_t estimatedKeysCount() override;

private:
    ObjectInfoPtr nextUnlocked(size_t processor);
    void createFilterAST(const String & any_key);
    void fillBufferForKey(const std::string & uri_key);

    const ObjectStoragePtr object_storage;
    const StorageObjectStorageConfigurationPtr configuration;
    const NamesAndTypesList virtual_columns;
    const NamesAndTypesList hive_columns;
    const std::optional<FormatSettings> format_settings;
    const bool throw_on_zero_files_match;
    /// Skip objects with a path segment starting with '_' or '.' (and not containing '=') below
    /// the non-glob prefix, the way every other reader of Hive-layout data does (Hive, Spark, Trino):
    /// such segments hold in-progress staging output and marker objects, not table data. Enabled by
    /// the per-engine skip_hidden_files settings and unconditionally for hive partition strategy.
    const bool skip_hidden_files;
    /// Size of the literal (glob-free) prefix of the glob path: only segments starting past it are checked.
    size_t hidden_check_prefix_size = 0;
    const LoggerPtr log;

    size_t index = 0;

    ObjectInfos object_infos;
    ObjectInfos * read_keys;
    ExpressionActionsPtr filter_expr;
    ObjectStorageIteratorPtr object_storage_iterator;
    bool recursive{false};
    bool match_web_paths_only{false};
    std::vector<String> expanded_keys;
    std::vector<String>::iterator expanded_keys_iter;

    std::unique_ptr<re2::RE2> matcher;

    bool is_finished = false;
    bool first_iteration = true;
    std::mutex next_mutex;
    const ContextPtr local_context;

    std::function<void(FileProgress)> file_progress_callback;

    size_t total_listed = 0;
    size_t total_glob_filtered = 0;
    size_t total_hidden_filtered = 0;
    size_t total_predicate_filtered = 0;
};

class StorageObjectStorageSource::KeysIterator : public IObjectIterator
{
public:
    KeysIterator(
        const Strings & keys_,
        ObjectStoragePtr object_storage_,
        const NamesAndTypesList & virtual_columns_,
        ObjectInfos * read_keys_,
        bool ignore_non_existent_files_,
        bool skip_object_metadata_,
        bool with_tags_,
        std::function<void(FileProgress)> file_progress_callback = {},
        ExpressionActionsPtr deferred_filter_actions_ = {},
        NamesAndTypesList hive_columns_ = {},
        String object_namespace_ = {},
        ContextPtr context_ = {},
        String archive_member_path_ = {},
        std::optional<FormatSettings> format_settings_ = std::nullopt);

    ~KeysIterator() override = default;

    ObjectInfoPtr next(size_t processor) override;

    size_t estimatedKeysCount() override { return keys.size(); }

private:
    const ObjectStoragePtr object_storage;
    const NamesAndTypesList virtual_columns;
    const std::function<void(FileProgress)> file_progress_callback;
    const std::vector<String> keys;
    std::atomic<size_t> index = 0;
    const bool ignore_non_existent_files;
    const bool skip_object_metadata;
    const bool with_tags;

    /// A `_path` / `_file` filter that could not be applied when the iterator was created, because a set
    /// in it was not ready yet (see `createFileIterator`). It is applied in `next`, when the pipeline
    /// already runs and the set is ready, before the object metadata is fetched.
    const ExpressionActionsPtr deferred_filter_actions;
    const NamesAndTypesList hive_columns;
    const std::optional<FormatSettings> format_settings;
    const String object_namespace;
    const ContextPtr context;
    /// A known archive member is part of the user-visible `_path` / `_file` value, although the
    /// iterator itself must fetch the outer archive object.
    const String archive_member_path;
};

/*
 * An archives iterator.
 * Allows to iterate files inside one or many archives.
 * `archives_iterator` is an iterator which iterates over different archives.
 * There are two ways to read files in archives:
 * 1. When we want to read one concete file in each archive.
 *    In this case we go through all archives, check if this certain file
 *    exists within this archive and read it if it exists.
 * 2. When we have a certain pattern of files we want to read in each archive.
 *    For this purpose we create a filter defined as IArchiveReader::NameFilter.
 */
class StorageObjectStorageSource::ArchiveIterator : public IObjectIterator, private WithContext
{
public:
    explicit ArchiveIterator(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        std::unique_ptr<IObjectIterator> archives_iterator_,
        ContextPtr context_,
        ObjectInfos * read_keys_,
        bool ignore_archive_globs_ = false);

    ObjectInfoPtr next(size_t processor) override;

    size_t estimatedKeysCount() override;

    void setEmitProfileEvents(bool value) override
    {
        emit_profile_events = value;
        archives_iterator->setEmitProfileEvents(value);
    }

    struct ObjectInfoInArchive : public ObjectInfo
    {
        ObjectInfoInArchive(
            ObjectInfoPtr archive_object_,
            const std::string & path_in_archive_,
            std::shared_ptr<IArchiveReader> archive_reader_,
            IArchiveReader::FileInfo && file_info_,
            std::optional<size_t> archive_entry_index_);

        [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> readFile() const;

        [[nodiscard]] std::string getFileName() const override
        {
            return path_in_archive;
        }

        [[nodiscard]] std::string getPath() const override
        {
            return archive_object->getPath() + "::" + path_in_archive;
        }

        [[nodiscard]] std::string getPathToArchive() const override
        {
            return archive_object->getPath();
        }

        [[nodiscard]] bool isArchive() const override { return true; }

        [[nodiscard]] size_t fileSizeInArchive() const override { return file_info.uncompressed_size; }

        [[nodiscard]] std::shared_ptr<ObjectInfo> clone() const override { return std::make_shared<ObjectInfoInArchive>(*this); }

        const ObjectInfoPtr archive_object;
        const std::string path_in_archive;
        const std::shared_ptr<IArchiveReader> archive_reader;
        const IArchiveReader::FileInfo file_info;
    };

private:
    std::shared_ptr<IArchiveReader> createArchiveReader(ObjectInfoPtr object_info) const;

    const ObjectStoragePtr object_storage;
    const bool is_path_in_archive_with_globs;
    const bool list_archive_only;
    /// Iterator which iterates through different archives.
    const std::unique_ptr<IObjectIterator> archives_iterator;
    /// Used when files inside archive are defined with a glob
    const IArchiveReader::NameFilter filter = {};
    const LoggerPtr log;
    /// Current file inside the archive.
    std::string path_in_archive = {};
    /// Read keys of files inside archives.
    ObjectInfos * read_keys;
    /// Object pointing to archive (NOT path within archive).
    ObjectInfoPtr archive_object;
    /// Reader of the archive.
    std::shared_ptr<IArchiveReader> archive_reader;
    /// File enumerator inside the archive.
    std::unique_ptr<IArchiveReader::FileEnumerator> file_enumerator;
    ArchiveEntryPositions entry_positions;

    bool ignore_archive_globs;

    std::mutex next_mutex;
};

}
