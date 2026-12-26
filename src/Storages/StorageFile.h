#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatSettings.h>
#include <IO/Archives/ArchiveEntryPositions.h>
#include <IO/Archives/IArchiveReader.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/LazilyReadFromFile.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/Cache/SchemaCache.h>
#include <Storages/IStorage.h>
#include <Storages/RowsToReadTotal.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Common/FileRenamer.h>
#include <Common/Logger.h>
#include <Common/RWLock.h>

#include <atomic>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <sys/stat.h>

namespace DB
{

class IOutputFormat;
using OutputFormatPtr = std::shared_ptr<IOutputFormat>;

class IInputFormat;
using InputFormatPtr = std::shared_ptr<IInputFormat>;

struct FileBucketInfo;
using FileBucketInfoPtr = std::shared_ptr<FileBucketInfo>;

class PullingPipelineExecutor;

struct FormatParserSharedResources;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;

struct ParquetCachedStatisticsFilter;

class StorageFile final : public IStorage
{
public:
    struct CommonArguments : public WithContext
    {
        StorageID table_id;
        std::string format_name;
        std::optional<FormatSettings> format_settings;
        std::string compression_method;
        const ColumnsDescription & columns;
        const ConstraintsDescription & constraints;
        const String & comment;
        const std::string rename_after_processing;
    };

    struct ArchiveInfo
    {
        std::vector<std::string> paths_to_archives;
        std::string path_in_archive; // used when reading a single file from archive
        IArchiveReader::NameFilter filter; // used when files inside archive are defined with a glob

        bool isSingleFileRead() const { return !filter; }
    };

    /// One or multiple files specified by user.
    /// Multiple files can be specified by using globs (e.g. "file*.parquet").
    /// The archive syntax is also supported (e.g. "archive*.zip::*.parquet").
    struct FileSource
    {
        Strings paths;
        bool with_globs = false;
        size_t total_bytes_to_read = 0;
        String path_for_partitioned_write;
        std::optional<String> format_from_filenames; /// Set if we managed to figure out which file format is used from the names of the file(s).
        std::optional<ArchiveInfo> archive_info; /// Set if the archive syntax is used.

        static FileSource parse(const String & source, const ContextPtr & context, std::optional<bool> allow_archive_path_syntax = {});
    };

    /// From file descriptor
    StorageFile(int table_fd_, const CommonArguments & args);

    /// From user's file
    StorageFile(FileSource file_source_, const CommonArguments & args);
    StorageFile(FileSource file_source_, bool distributed_processing_, CommonArguments args);

    /// From table in database
    StorageFile(const std::string & relative_table_dir_path, const CommonArguments & args);

    explicit StorageFile(const CommonArguments & args);

    std::string getName() const override { return "File"; }

    /// The concrete data format resolved for this table (after schema/format inference).
    /// Used by the unified `URL` engine to persist the delegate's inferred format.
    const String & getFormatName() const { return format_name; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(
        const ASTPtr & query,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr context,
        bool async_insert) override;
    bool locksTableUntilSinkFinishes() const override { return true; }

    void truncate(
        const ASTPtr & /*query*/,
        const StorageMetadataPtr & /* metadata_snapshot */,
        ContextPtr /* context */,
        TableExclusiveLockHolder &) override;

    /// Puts the table in readonly mode: `INSERT` and `TRUNCATE` are refused, as for a path with globs.
    void setReadOnly() { read_only = true; }

    void checkInsertIsAllowed(ContextPtr context) const override;

    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    bool storesDataOnDisk() const override;
    bool hasUnreplicatedTableDataOnDisk() const override;
    Strings getDataPaths() const override;

    /// Check if the format supports reading only some subset of columns.
    /// Is is useful because such formats could effectively skip unknown columns
    /// So we can create a header of only required columns in read method and ask
    /// format to read only them. Note: this hack cannot be done with ordinary formats like TSV.
    bool supportsSubsetOfColumns(const ContextPtr & context) const;

    /// Things required for PREWHERE.
    bool supportsPrewhere() const override;
    bool canMoveConditionsToPrewhere() const override;
    std::optional<NameSet> supportedPrewhereColumns() const override;
    ColumnSizeByName getColumnSizes() const override;

    bool supportsSubcolumns() const override { return true; }
    bool supportsOptimizationToSubcolumns() const override { return false; }
    /// Unlike `.null`/`.size0`, a tuple element is a real leaf in the file, so the format can serve
    /// `t.x` on its own and prune on it.
    bool supportsOptimizationToTupleElementSubcolumns() const override { return true; }
    bool supportsOptimizationToMapKeysAndValuesSubcolumns() const override { return true; }

    bool supportsColumnsWithDynamicStructure() const override { return true; }

    bool prefersLargeBlocks() const override;

    bool parallelizeOutputAfterReading(ContextPtr context) const override;
    size_t getMaxReadStreams(size_t num_streams, ContextPtr) override;

    bool supportsPartitionBy() const override { return true; }

    static ColumnsDescription getTableStructureFromFile(
        const String & format,
        const std::vector<String> & paths,
        const String & compression_method,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context,
        const std::optional<ArchiveInfo> & archive_info = std::nullopt);

    static std::pair<ColumnsDescription, String> getTableStructureAndFormatFromFile(
        const std::vector<String> & paths,
        const String & compression_method,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context,
        const std::optional<ArchiveInfo> & archive_info = std::nullopt);

    static SchemaCache & getSchemaCache(const ContextPtr & context);

    /// A write to the source other than an insert into it (renaming the files read, recording the rows an
    /// input format skipped): needs `WRITE ON FILE` and is refused in readonly mode.
    static void checkAccessForWritingFiles(const ContextPtr & context);

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }

    void addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const override;

    /// Lazy materialization (see LazilyReadFromFile): creates a source that reads only the
    /// specified rows of the specified files, in the given file order, rows within a file in
    /// ascending order. Fails close if a file does not match the captured generation token.
    static std::shared_ptr<ISource> createLazyRowsSource(
        std::shared_ptr<StorageFile> storage,
        const ReadFromFormatInfo & info,
        const ContextPtr & context,
        size_t max_block_size,
        VectorWithMemoryTracking<FileLazyMaterializingRows::FileRows> files);

protected:
    friend class StorageFileSource;
    friend class StorageFileSink;
    friend class ReadFromFile;
    friend class StorageFileLazyRowsSource;

private:
    std::pair<ColumnsDescription, String> getTableStructureAndFormatFromFileDescriptor(std::optional<String> format, const ContextPtr & context);

    static std::pair<ColumnsDescription, String> getTableStructureAndFormatFromFileImpl(
        std::optional<String> format,
        const std::vector<String> & paths,
        const String & compression_method,
        const std::optional<FormatSettings> & format_settings,
        const ContextPtr & context,
        const std::optional<ArchiveInfo> & archive_info = std::nullopt);

    void setStorageMetadata(const CommonArguments & args);

    void throwIfReadOnly() const;

    std::string format_name;
    // We use format settings from global context + CREATE query for File table
    // function -- in this case, format_settings is set.
    // For `file` table function, we use format settings from current user context,
    // in this case, format_settings is not set.
    std::optional<FormatSettings> format_settings;

    int table_fd = -1;
    String compression_method;

    std::string base_path;

    /// The list of the files of the table. A write mutates it - an insert with
    /// `engine_file_allow_create_multiple_files` or `engine_file_split_on_write_by_size_bytes` appends the new
    /// numbered files to it, and a truncating insert retires them - while a read snapshots it at planning time,
    /// so every access outside the constructors goes through the accessors below and is guarded by `paths_mutex`.
    std::vector<std::string> paths;
    /// The files of `paths` written by an insert with `engine_file_split_on_write_by_size_bytes`. A truncating
    /// insert that is not split itself deletes only these: the files that an insert stepped aside into with
    /// `engine_file_allow_create_multiple_files` alone are kept, as they always were.
    std::unordered_set<std::string> paths_written_by_split;
    mutable std::mutex paths_mutex;

    /// A copy of the list of the files, safe to use while a concurrent insert is appending to it.
    std::vector<std::string> getPathsSnapshot() const;
    size_t getPathsCount() const;
    void setPaths(std::vector<std::string> new_paths);
    /// Appends a file to the list, unless it is already there.
    void appendPath(const std::string & path, bool written_by_split);
    /// The files after the first one that were written by an insert split by size, in the order of the list.
    std::vector<std::string> getSplitTailSnapshot() const;
    /// Drops a file from the list. Used to retire a file as soon as it has been deleted.
    void retirePath(const std::string & path);
    /// Replaces a file in the list, keeping its position. Used when a file is renamed after processing.
    void renamePath(const std::string & path, const std::string & new_path);

    std::optional<ArchiveInfo> archive_info;

    bool is_db_table = true;        /// Table is stored in real database, not user's file
    bool use_table_fd = false;      /// Use table_fd instead of path

    bool supports_prewhere = false;

    /// One query may read this table from several sources at once: one per stream, one for the lazy-materialization
    /// pass, one per table expression in a self-join. A repeat Read by the query already holding it is admitted.
    mutable RWLock rwlock = RWLockImpl::create();

    RWLockImpl::LockHolder tryLockRwlock(RWLockImpl::Type type, const ContextPtr & context) const;
    RWLockImpl::LockHolder lockRwlock(RWLockImpl::Type type, const ContextPtr & context) const;

    LoggerPtr log = getLogger("StorageFile");

    /// Total number of bytes to read (sums for multiple files in case of globs). Needed for progress bar.
    size_t total_bytes_to_read = 0;

    String path_for_partitioned_write;

    bool is_path_with_globs = false;

    /// These buffers are needed for schema inference when data source
    /// is file descriptor. See getTableStructureFromFileDescriptor.
    std::unique_ptr<ReadBuffer> read_buffer_from_fd;
    std::unique_ptr<ReadBuffer> peekable_read_buffer_from_fd;
    std::atomic<bool> has_peekable_read_buffer_from_fd = false;

    // Counts the number of readers
    std::atomic<int32_t> readers_counter = 0;
    FileRenamer file_renamer;
    std::atomic<bool> read_only = false;
    bool was_renamed = false;
    bool distributed_processing = false;
    NamesAndTypesList file_columns;
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
};

class StorageFileSource final : public ISource, WithContext
{
public:
    class FilesIterator : WithContext
    {
    public:
        explicit FilesIterator(
            const Strings & files_,
            std::optional<StorageFile::ArchiveInfo> archive_info_,
            const ActionsDAG::Node * predicate,
            const NamesAndTypesList & virtual_columns_,
            const NamesAndTypesList & hive_columns_,
            const ContextPtr & context_,
            bool distributed_processing_ = false,
            String archive_member_path_ = {},
            std::optional<FormatSettings> format_settings_ = std::nullopt,
            RWLockImpl::LockHolder read_lock_ = {});

        String next();

        /// The number of files the iterator was created with, before the `_path` / `_file` filter.
        size_t getTotalFilesCount() const { return total_files_count; }

        /// Releases the shared lock on the storage that the file list was taken under, see `read_lock`.
        /// Called by the last reader when it needs the exclusive lock to rename the files it has read.
        void releaseReadLock()
        {
            read_lock.reset();
        }

        /// The files `next` returns, if they are known before reading: not with distributed processing,
        /// from an archive, or with a `_path` / `_file` filter that can only be applied while reading.
        std::optional<Strings> tryGetFiles() const;

        bool isReadFromArchive() const
        {
            return archive_info.has_value();
        }

        bool validFileInArchive(const std::string & path) const
        {
            return archive_info->filter(path);
        }

        bool isSingleFileReadFromArchive() const
        {
            return archive_info->isSingleFileRead();
        }

        const String & getFileNameInArchive();
private:
        std::vector<std::string> files;

        std::optional<StorageFile::ArchiveInfo> archive_info;

        std::atomic<size_t> index = 0;

        bool distributed_processing;

        /// A `_path` / `_file` filter that could not be applied while the iterator was created,
        /// because a set in it was not ready yet. It is applied in `next`, when the pipeline runs,
        /// before a file is opened.
        ExpressionActionsPtr deferred_filter_actions;
        NamesAndTypesList virtual_columns;
        NamesAndTypesList hive_columns;
        const std::optional<FormatSettings> format_settings;
        /// A known archive member is part of the user-visible `_path` / `_file` value, although
        /// this iterator must open the outer archive file.
        const String archive_member_path;

        size_t total_files_count = 0;

        /// The shared lock on `StorageFile::rwlock` that the file list was taken under. A writer holds
        /// the exclusive lock for the whole insert and publishes the files it has written one by one,
        /// so the list is a consistent set of complete files only while no writer is active. The lock
        /// is taken when the list is snapshotted (at planning time, which happens before the sources
        /// are created), and it stays held for as long as a source reads from this list, because every
        /// source shares this iterator. The sources take no lock of their own.
        RWLockImpl::LockHolder read_lock;
    };

    using FilesIteratorPtr = std::shared_ptr<FilesIterator>;

    /// The query condition cache key of a TopN (`ORDER BY ... LIMIT n`) read. Which row groups of a
    /// file the TopN filter lets through depends on the running threshold, which is established from
    /// the rows of *every* file the query reads, so the key covers the TopK plan, the predicate and
    /// the version tokens of all these files (see `ReadFromFile::makeTopKQueryConditionCacheKey`). A file whose
    /// token at open differs from the one recorded here must not use the key.
    struct TopKQueryConditionCacheKey
    {
        UInt64 condition_hash = 0;
        /// A printable description of the key for `system.query_condition_cache`.
        String condition;
        std::unordered_map<String, String> file_version_tokens;

        enum class State : uint8_t
        {
            /// No entry under the key has been used yet, and every file read so far is in the version
            /// the key was made for.
            Valid,
            /// An entry under the key has been used to skip row groups.
            Used,
            /// A file of the query turned out to be read in another version than the one the key was made
            /// for: the key no longer describes the files whose rows make the threshold, so it must
            /// neither be consulted nor written any more.
            Invalidated,
        };
        /// A single atomic, so that either an entry is used before the key is invalidated (and the query
        /// fails), or it is not used at all.
        mutable std::atomic<State> state = State::Valid;

        bool isInvalidated() const { return state.load() == State::Invalidated; }
    };
    using TopKQueryConditionCacheKeyPtr = std::shared_ptr<const TopKQueryConditionCacheKey>;

    /// A single file that is read by several sources in parallel, which take its buckets (subsets of the
    /// row groups) one at a time. Made by `ReadFromFile::trySplitSingleFile` and shared by these sources.
    struct SplitFile
    {
        String path;
        /// The version of the file that was split, see `computeFileCacheVersionToken`. The buckets
        /// describe this version only, so every source checks that it reads this version.
        String file_cache_version;
        VectorWithMemoryTracking<FileBucketInfoPtr> buckets;
        std::atomic<size_t> next_bucket = 0;

        /// The rows of all buckets, if known.
        std::optional<size_t> getNumRows() const;

        /// Every source reads only the row groups of the buckets it takes, so the query condition cache entry
        /// for the file can be written only after all buckets are read.
        std::mutex mutex;
        size_t buckets_read TSA_GUARDED_BY(mutex) = 0;
        bool can_write_query_condition_cache TSA_GUARDED_BY(mutex) = true;
        size_t total_row_groups TSA_GUARDED_BY(mutex) = 0;
        std::unordered_set<size_t> matched_row_groups TSA_GUARDED_BY(mutex);
    };
    using SplitFilePtr = std::shared_ptr<SplitFile>;

    StorageFileSource(
        const ReadFromFormatInfo & info,
        std::shared_ptr<StorageFile> storage_,
        const ContextPtr & context_,
        UInt64 max_block_size_,
        FilesIteratorPtr files_iterator_,
        std::unique_ptr<ReadBuffer> read_buf_,
        bool need_only_count_,
        bool count_in_one_chunk_,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        FormatFilterInfoPtr format_filter_info_,
        LazyFileRegistryPtr lazy_row_index_registry_ = nullptr,
        TopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key_ = nullptr,
        const UUID & query_condition_cache_table_id_ = UUIDHelpers::Nil,
        SplitFilePtr split_file_ = nullptr,
        RowsToReadTotalPtr rows_to_read_total_ = nullptr);

    /**
      * If specified option --rename_files_after_processing and files created by TableFunctionFile
      * Last reader will rename files according to specified pattern if desctuctor of reader was called without uncaught exceptions
      */
    void beforeDestroy();

    ~StorageFileSource() override;

    String getName() const override
    {
        return storage->getName();
    }

    bool tryGetCountFromCache(const struct stat & file_stat);

    Chunk generate() override;

    void onFinish() override;

    void addNumRowsToCache(const String & path, size_t num_rows) const;

    std::optional<size_t> tryGetNumRowsFromCache(const String & path, time_t last_mod_time) const;

    /// The TopK query condition cache key if it applies to the version of the file being read.
    std::optional<UInt64> getTopKConditionHashForCurrentFile() const;

    /// Invalidates the TopK query condition cache key if the file being read is not in the version the
    /// key was made for; `still_holds` is false if the file has changed since it was opened.
    void checkTopKQueryConditionCacheKeyHolds(bool still_holds) const;

    /// Whether the cached Parquet statistics of the current file version show that no row group can match the filter.
    bool canSkipFileByCachedStatistics();

    /// Writes `pending_top_k_query_condition_cache_entries` to the query condition cache.
    void writePendingTopKQueryConditionCacheEntries();

    /// Records the row groups of the bucket of `split_file` this source has read that produced rows,
    /// and writes the query condition cache entry for the file once all buckets are read.
    void finishReadingSplitFileBucket();

    std::shared_ptr<StorageFile> storage;
    FilesIteratorPtr files_iterator;
    String current_path;
    std::optional<size_t> current_file_size;
    std::optional<Poco::Timestamp> current_file_last_modified;
    /// Sub-second precision token for the cache key, derived from the same `stat`
    /// as `current_file_last_modified`. Kept separate so the user-visible
    /// `_last_modified` virtual column keeps its existing second resolution while
    /// the format metadata cache (e.g. Parquet footer cache) is invalidated even
    /// for in-place rewrites within the same wall-clock second.
    std::optional<String> current_file_cache_version;
    /// Whether `current_file_cache_version` can be trusted as a rewrite-proof version
    /// token: filesystem timestamps are coarser than the wall clock, so the token only
    /// proves a rewrite once the last modification is comfortably in the past (see the
    /// settle check in `generate`). The query condition cache skips data based on the
    /// token, so it must fail close and stay bypassed while this is false.
    bool current_file_version_settled = false;
    bool cached_statistics_filter_prepared = false;
    std::shared_ptr<const ParquetCachedStatisticsFilter> cached_statistics_filter;
    struct stat current_archive_stat{};
    std::optional<String> filename_override;
    Block sample_block;
    /// The archive reader's own buffer when `read_buf` decompresses a file inside an archive. Declared before `read_buf`,
    /// which references it, so that it is destroyed after.
    std::unique_ptr<ReadBuffer> archive_entry_read_buf;
    std::unique_ptr<ReadBuffer> read_buf;
    InputFormatPtr input_format;
    std::unique_ptr<QueryPipeline> pipeline;
    std::unique_ptr<PullingPipelineExecutor> reader;
    FormatParserSharedResourcesPtr parser_shared_resources;
    FormatFilterInfoPtr format_filter_info;
    /// The `table_id` of the query condition cache entries (see `QueryConditionCache::getTableIdForFileEntries`).
    UUID query_condition_cache_table_id = UUIDHelpers::Nil;
    TopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key;

    /// A file read by a TopN read, whose query condition cache entry is written only when the source
    /// is destroyed: the row groups without a row of the result are known only once the threshold is
    /// final, and while the file is read, its rows may still wait for the sorting transforms.
    struct PendingTopKQueryConditionCacheEntry
    {
        String cache_file_key;
        size_t total_row_groups = 0;
        VectorWithMemoryTracking<size_t> matched_row_groups;
        /// The best value of the sort column in each matched row group, see `IInputFormat::getTopKBestValuesOfBuckets`.
        VectorWithMemoryTracking<std::pair<size_t, Field>> best_values;
    };
    std::vector<PendingTopKQueryConditionCacheEntry> pending_top_k_query_condition_cache_entries;

    /// If set, this source reads the buckets of `split_file` it takes; `split_file_bucket` is the current one.
    SplitFilePtr split_file;
    size_t split_file_bucket = 0;

    /// Counts each file, or bucket of a split file, for the total of the progress bar.
    RowsToReadCounter rows_to_read_counter;

    std::shared_ptr<IArchiveReader> archive_reader;
    std::unique_ptr<IArchiveReader::FileEnumerator> file_enumerator;
    ArchiveEntryPositions entry_positions;
    /// The row count cache key of the archive entry being read, unset for a plain file.
    std::optional<String> current_archive_entry_cache_key;

    ColumnsDescription columns_description;
    NamesAndTypesList requested_columns;
    NamesAndTypesList requested_virtual_columns;
    Block block_for_format;
    /// See `getColumnNamesHashForNumRowsCache`, computed once since the header and the format do not change between files.
    std::optional<UInt128> num_rows_cache_header_hash;
    SerializationInfoByName serialization_hints;
    NameSet map_columns_read_by_keys;
    NameSet map_columns_read_by_values;
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    NamesAndTypesList hive_partition_columns_read_by_defaults;

    UInt64 max_block_size;

    bool finished_generate = false;
    bool need_only_count = false;
    const bool count_in_one_chunk = false;
    size_t total_rows_in_file = 0;

    /// Lazy materialization: when set, a `__global_row_index` column is appended to every chunk
    /// (the header must contain it), and every file is registered in the registry so that the
    /// lazy branch can find it by index. See LazilyReadFromFile.
    LazyFileRegistryPtr lazy_row_index_registry;
    /// The registry index of the file currently being read. Assigned on the first chunk.
    std::optional<UInt64> current_file_index;
};

class ReadFromFile : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromFile"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    void applyFilters(ActionDAGNodes added_filter_nodes) override;
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override;
    bool canUpdatePrewhereInfoMultipleTimes() const override { return false; }

    /// Removes only the PREWHERE inputs that the steps above do not use.
    bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    /// TopN dynamic filtering: only the Parquet reader consumes `FormatFilterInfo::top_k_filter`,
    /// and only for a sort column it physically reads from the file.
    bool supportsTopKDynamicFilter(const ColumnWithTypeAndName & sort_column) const override;
    void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> info_) override { top_k_filter = std::move(info_); }
    bool supportsTopKStatisticsOnlyFilter() const override { return true; }

    bool supportsMinMaxFromStatistics() const override;
    void setMinMaxFromStatistics() override { read_min_max_from_statistics = true; }

    bool canSkipDataByFilterOn(const ColumnWithTypeAndName & column) const override;

    ReadFromFile(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        std::shared_ptr<StorageFile> storage_,
        ReadFromFormatInfo info_,
        const bool need_only_count_,
        size_t max_block_size_,
        size_t num_streams_)
        : SourceStepWithFilter(std::make_shared<const Block>(info_.source_header), column_names_, query_info_, storage_snapshot_, context_)
        , storage(std::move(storage_))
        , info(std::move(info_))
        , need_only_count(need_only_count_)
        , max_block_size(max_block_size_)
        , max_num_streams(num_streams_)
    {
    }

    /// Lazy materialization support (see optimizeLazyMaterialization2).
    bool canUseLazyMaterialization() const;

    /// Reduces the set of columns this step reads to `required_names` (plus the columns the
    /// PREWHERE / row-level filter needs, virtual columns and hive partition columns), makes the
    /// step append a `__global_row_index` column to the output, and returns a step that lazily
    /// reads the removed columns. Returns nullptr if there is nothing to defer.
    std::unique_ptr<LazilyReadFromFile> keepOnlyRequiredColumnsAndCreateLazyReadStep(const NameSet & required_names);

    LazyFileRegistryPtr getLazyRowIndexRegistry() const { return lazy_row_index_registry; }

private:
    StorageFileSource::TopKQueryConditionCacheKeyPtr makeTopKQueryConditionCacheKey() const;

    /// If the query reads a single file that can be split into buckets, returns the buckets to read by
    /// separate sources. Otherwise the file is read by one source, whose reader may still use several
    /// threads, but that is much less efficient: the rest of the pipeline then starts with a single
    /// stream, and the reader can't keep as many threads busy as independent sources do.
    /// Takes the read lock of the storage into `read_lock` before looking at the file, so that the
    /// caller keeps it until the sources (which share the locked `files_iterator`) are constructed.
    StorageFileSource::SplitFilePtr trySplitSingleFile(
        const FormatFilterInfoPtr & format_filter_info, const UUID & query_condition_cache_table_id, RWLockImpl::LockHolder & read_lock) const;

    std::shared_ptr<StorageFile> storage;
    ReadFromFormatInfo info;
    const bool need_only_count;

    size_t max_block_size;
    const size_t max_num_streams;

    std::shared_ptr<StorageFileSource::FilesIterator> files_iterator;
    std::shared_ptr<const FormatTopKFilterInfo> top_k_filter;
    bool read_min_max_from_statistics = false;

    /// Lazy materialization: set iff keepOnlyRequiredColumnsAndCreateLazyReadStep was called.
    LazyFileRegistryPtr lazy_row_index_registry;

    void createIterator(const ActionsDAG::Node * predicate);
};

}
