#pragma once

#include <Common/SharedMutex.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/ConditionTemplate.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>
#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/MergeTreeIndexReader.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <roaring/roaring.hh>

namespace DB
{

class IMergeTreeDataPart;
using DataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;

struct SkipIndexReadInput;

/// The readers of the skip indexes evaluated at read time over one part, by index name, kept by a thread that reads tasks
/// of the part one after another and evaluates the indexes for each, so that a task does not open the index streams again.
/// A struct, not an alias of the map, so that `MergeTreeReadTask.h` can declare it without including the map.
struct SkipIndexReadersOfPart
{
    /// A null reader: the part has no file of the index (e.g. added by `ALTER TABLE ... ADD INDEX` and not materialized),
    /// later tasks skip it without looking for the file again.
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<MergeTreeIndexReader>> readers;
    /// The same for the skip indexes of JOIN runtime filters, apart: an index can be both useful and one of them, and each
    /// use reads its own granules.
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<MergeTreeIndexReader>> runtime_filter_readers;
    /// The reader of the `minmax` index of top-K pruning.
    std::unique_ptr<MergeTreeIndexReader> top_k_reader;
};

struct SkipIndexReadResult
{
    /// Granules selected by skip index(es) at read time, from `first_mark` on: those of a part, or of the ranges of a
    /// read task that evaluates the indexes itself.
    std::vector<bool> granules_selected;
    size_t first_mark = 0;
    /// Evaluated over the ranges of one read task, which reads no mark outside them.
    bool for_task = false;
    std::shared_ptr<MergeTreeIndexBulkGranulesMinMax> min_max_index_for_top_k;
    TopKThresholdTrackerPtr threshold_tracker;

    /// The primary index of the part, for skipping granules by the running top-K threshold through the
    /// primary key: `top_k_primary_key_column_position` is the position of the threshold column among the
    /// key columns. Null when the threshold column is not a primary key column.
    std::shared_ptr<const Columns> primary_index_for_top_k;
    size_t top_k_primary_key_column_position = 0;

    /// Whether every row of the granule lies beyond the running top-K threshold according to the primary index.
    [[nodiscard]] bool isGranuleBeyondTopKThreshold(size_t mark) const;

    /// Whether granules may be dropped by something other than the primary-key top-K check above: skip indexes
    /// (the `minmax` top-K one included) or JOIN runtime filters.
    bool may_skip_granules_besides_top_k_primary_key = true;
    /// Built while some JOIN runtime filter was not ready yet, so it does not prune by it.
    bool built_before_runtime_filters = false;
    /// Whether `RuntimeFilterGranulesConsidered` counts the granules of the part already: a build without any ready
    /// filter does not.
    bool runtime_filter_granules_considered = false;
    /// Pre-computed index granules for indexes created for the whole part.
    IndexGranulesMap index_granules;
};

using SkipIndexReadResultPtr = std::shared_ptr<SkipIndexReadResult>;

class MergeTreeSkipIndexReader
{
public:
    /// Builds a predicate into the DAG to prune granules at read time, or nullptr for none.
    using DynamicPredicateBuilder = std::function<const ActionsDAG::Node *(ActionsDAG &)>;

    /// Whether a dynamic skip index should be applied at read time.
    using DynamicSkipIndexFilter = std::function<bool(const IMergeTreeIndex &)>;

    /// Whether all JOIN runtime filters the dynamic predicates are built from are ready.
    using RuntimeFiltersReadyCheck = std::function<bool()>;

    MergeTreeSkipIndexReader(
        UsefulSkipIndexes skip_indexes_,
        IndexReadTasks index_read_tasks_,
        ConditionTemplate<KeyCondition>::Ptr key_condition_rpn_template_,
        bool use_for_disjunctions_,
        MarkCachePtr mark_cache_,
        UncompressedCachePtr uncompressed_cache_,
        VectorSimilarityIndexCachePtr vector_similarity_index_cache_,
        MergeTreeReaderSettings reader_settings_,
        DynamicPredicateBuilder dynamic_predicate_builder_,
        bool prune_primary_key_,
        MergeTreeIndices dynamic_skip_indexes_,
        DynamicSkipIndexFilter dynamic_skip_index_filter_,
        ContextPtr context_,
        LoggerPtr log_);

    /// `readers_of_part`: given when the input is the ranges of one read task, not those of the part, with the readers
    /// kept by the previous tasks of the part.
    /// With `result_before_runtime_filters`, a result of the part built before the JOIN runtime filters were ready, builds
    /// it again: prunes its selected granules by the filters and keeps the rest of it, without reading the skip indexes
    /// of the query condition again.
    SkipIndexReadResultPtr read(
        const MergeTreeDataPartInfoForReaderPtr & part_info,
        const SkipIndexReadInput & input,
        const StorageMetadataPtr & metadata_snapshot,
        const NameSet & all_updated_columns,
        const NameSet & value_updated_columns,
        SkipIndexReadersOfPart * readers_of_part = nullptr,
        const SkipIndexReadResult * result_before_runtime_filters = nullptr);

    /// Whether `read` prunes by JOIN runtime filters. It takes the filters published when it builds a result, of a part or
    /// of a task, fail-open: a filter that is not ready yet prunes nothing. Unless the result is built again (see
    /// `setRuntimeFiltersReadyCheck`), it must not be built before the build side has published the filters.
    bool hasRuntimeFilters() const;

    /// The largest `GRANULARITY` of the skip indexes `read` evaluates: the useful ones, the `minmax` index of top-K pruning
    /// and those of JOIN runtime filters; 0 without any, or if it also prunes by a text index, which is evaluated per
    /// part. `read` decides each mark of its input by the index granules of that mark alone, so each task of a part can
    /// call it over its own ranges.
    size_t getMaxGranularityOfSkipIndexes() const;

    /// Lets `canSkipMark` skip granules by the primary key against a top-K threshold that becomes known
    /// while reading (see `TopKThresholdTracker`): the threshold column is the primary key column at
    /// `primary_key_column_position`.
    void setTopKPrimaryKeyPruning(size_t primary_key_column_position, TopKThresholdTrackerPtr tracker);

    /// Prunes by the global row index `_part_starting_offset + _part_offset` with the predicate the builder makes on it.
    void setGlobalRowIndexPruning(DynamicPredicateBuilder predicate_builder);

    /// Lets the pool rebuild a result built before the JOIN runtime filters were ready, once they are. Without it a result
    /// is never rebuilt. Only the tasks of the part that start after the filters are ready see the rebuilt result: the
    /// ranges of the tasks that already started are not narrowed, and a part whose last task started before is not
    /// pruned by the filters at all.
    /// Once the check is true, the conditions built from the filters are also kept for the next calls of `read`, instead
    /// of being built again for every part or task.
    void setRuntimeFiltersReadyCheck(RuntimeFiltersReadyCheck check) { runtime_filters_ready = std::move(check); }

    /// Whether `result` was built before the JOIN runtime filters were ready, and they are ready now.
    bool needsRebuildWithRuntimeFilters(const SkipIndexReadResult & result) const;

    void cancel() noexcept { is_cancelled = true; }

private:
    UsefulSkipIndexes skip_indexes;
    IndexReadTasks index_read_tasks;
    ConditionTemplate<KeyCondition>::Ptr key_condition_rpn_template;
    bool use_for_disjunctions;
    MarkCachePtr mark_cache;
    UncompressedCachePtr uncompressed_cache;
    VectorSimilarityIndexCachePtr vector_similarity_index_cache;
    MergeTreeReaderSettings reader_settings;

    DynamicPredicateBuilder dynamic_predicate_builder;
    bool prune_primary_key = false;
    /// Builds the predicate on `_part_starting_offset + _part_offset`, the global row index of the read: a granule is
    /// dropped if the range of global row indexes of its rows does not satisfy it. Unset if not pruned this way.
    DynamicPredicateBuilder global_row_index_predicate_builder;
    /// Computes the global row index from the two virtual columns: the key of the condition that prunes by it.
    ExpressionActionsPtr global_row_index_key_expression;
    MergeTreeIndices dynamic_skip_indexes;
    DynamicSkipIndexFilter dynamic_skip_index_filter;
    RuntimeFiltersReadyCheck runtime_filters_ready;

    std::optional<size_t> top_k_primary_key_column_position;
    TopKThresholdTrackerPtr top_k_threshold_tracker;
    ContextPtr context;
    LoggerPtr log;

    /// The predicates of the JOIN runtime filters and the conditions on the primary key, the global row index and the
    /// skip indexes made from them, which do not depend on the part.
    struct RuntimeFilterConditions;
    std::shared_ptr<const RuntimeFilterConditions> buildRuntimeFilterConditions(const StorageMetadataPtr & metadata_snapshot) const;
    std::shared_ptr<const RuntimeFilterConditions> getRuntimeFilterConditions(const StorageMetadataPtr & metadata_snapshot);

    std::mutex runtime_filter_conditions_mutex;
    /// Built once the runtime filters were ready, for `runtime_filter_conditions_metadata`.
    std::shared_ptr<const RuntimeFilterConditions> runtime_filter_conditions TSA_GUARDED_BY(runtime_filter_conditions_mutex);
    StorageMetadataPtr runtime_filter_conditions_metadata TSA_GUARDED_BY(runtime_filter_conditions_mutex);

    std::atomic_bool is_cancelled = false;
};

using MergeTreeSkipIndexReaderPtr = std::shared_ptr<MergeTreeSkipIndexReader>;

struct ProjectionIndexBitmap;
using ProjectionIndexBitmapPtr = std::shared_ptr<ProjectionIndexBitmap>;

/// A bitmap wrapper for either 32-bit or 64-bit Roaring bitmaps, used in projection index processing.
struct ProjectionIndexBitmap
{
    enum class BitmapType
    {
        Bitmap32, // For roaring_bitmap_t (32-bit)
        Bitmap64 // For roaring64_bitmap_t (64-bit)
    };

    union BitmapUnion
    {
        roaring::api::roaring_bitmap_t * bitmap32;
        roaring::api::roaring64_bitmap_t * bitmap64;
        BitmapUnion() : bitmap32(nullptr) {}
    };

    BitmapType type;
    BitmapUnion data;

    explicit ProjectionIndexBitmap(BitmapType bitmap_type);
    ~ProjectionIndexBitmap();

    // Non-copyable
    ProjectionIndexBitmap(const ProjectionIndexBitmap &) = delete;
    ProjectionIndexBitmap & operator=(const ProjectionIndexBitmap &) = delete;

    static ProjectionIndexBitmapPtr create32();
    static ProjectionIndexBitmapPtr create64();

    void intersectWith(const ProjectionIndexBitmap & other);
    void unionWith(const ProjectionIndexBitmap & other);
    [[nodiscard]] size_t cardinality() const;
    [[nodiscard]] bool empty() const;

    template <typename Offset>
    bool contains(std::type_identity_t<Offset> value);

    template <typename Offset>
    void add(std::type_identity_t<Offset> value);

    template <typename Offset>
    void addBulk(const std::type_identity_t<Offset> * values, size_t size);

    /// Checks whether the bitmap has no bits set in the range [begin, end).
    [[nodiscard]] bool rangeAllZero(size_t begin, size_t end) const;

    /// Appends a `PaddedPODArray<UInt8>` in the range [starting_row, starting_row + num_rows)
    /// with `1`s at positions corresponding to values present in the bitmap.
    ///
    /// For example, if the bitmap contains values {101, 103} and `starting_row = 100`, `num_rows = 5`,
    /// the resulting buffer segment (of size `num_rows`) will be: [0, 1, 0, 1, 0].
    ///
    /// The method resizes the `filter` array by appending `num_rows` zero-initialized bytes to it,
    /// and writes `1` to positions where a row number is found in the bitmap.
    ///
    /// Returns true if at least one value in the bitmap falls within the specified range.
    bool appendToFilter(PaddedPODArray<UInt8> & filter, size_t starting_row, size_t num_rows) const;
};

class MergeTreeSelectProcessor;
using MergeTreeSelectProcessorPtr = std::unique_ptr<MergeTreeSelectProcessor>;
class MergeTreeReadPoolProjectionIndex;

class SingleProjectionIndexReader
{
public:
    SingleProjectionIndexReader(
        std::shared_ptr<MergeTreeReadPoolProjectionIndex> pool,
        PrewhereInfoPtr prewhere_info,
        const ExpressionActionsSettings & actions_settings,
        const MergeTreeReaderSettings & reader_settings);

    /// Reads the mark ranges of the projection part `ranges` and keeps the offsets that fall into `parent_ranges`.
    ProjectionIndexBitmapPtr read(const RangesInDataPart & ranges, const PartOffsetRanges & parent_ranges);

    void cancel() noexcept;

private:
    std::shared_ptr<MergeTreeReadPoolProjectionIndex> projection_index_read_pool;
    MergeTreeSelectProcessorPtr processor;
};

using ProjectionIndexReaderByName = std::unordered_map<String, SingleProjectionIndexReader>;

/// The read of one projection part, cut into tasks of consecutive mark ranges that several threads can run.
class ProjectionIndexReadTasks
{
public:
    ProjectionIndexReadTasks(SingleProjectionIndexReader & reader_, const RangesInDataPart & ranges, size_t num_tasks);

    /// Runs tasks until none is left or one of them failed.
    void run() noexcept;

    /// Called when no thread runs the tasks. Rethrows the first exception of a task, returns nullptr if a task returned
    /// no bitmap, otherwise the union of the bitmaps of the tasks.
    ProjectionIndexBitmapPtr finish();

private:
    SingleProjectionIndexReader & reader;
    const PartOffsetRanges & parent_ranges;
    std::vector<RangesInDataPart> tasks;
    std::vector<ProjectionIndexBitmapPtr> bitmaps;
    std::atomic<size_t> next_task = 0;
    std::atomic<bool> failed = false;
    std::mutex exception_mutex;
    std::exception_ptr exception;
};

/// Lets the threads that wait for the index read result of a part run the tasks of its projection parts.
class ProjectionIndexReadSharing
{
public:
    explicit ProjectionIndexReadSharing(size_t max_helpers_) : max_helpers(max_helpers_) {}

    /// The building thread: makes `tasks` available, runs them together with the helpers, returns when none runs them.
    void run(ProjectionIndexReadTasks & tasks);

    /// The building thread, on every exit: the result is built or failed, the helpers stop waiting.
    void finish();

    /// A waiting thread: runs the published tasks until `finish`. Returns at once if `max_helpers` threads already help.
    void help();

private:
    std::mutex mutex;
    /// Helpers wait on it for new tasks or `finish`.
    std::condition_variable helpers_cv;
    /// The building thread waits on it for `running == 0`.
    std::condition_variable builder_cv;
    ProjectionIndexReadTasks * current = nullptr;
    size_t generation = 0;
    size_t running = 0;
    size_t helpers = 0;
    const size_t max_helpers;
    bool finished = false;
};

class MergeTreeProjectionIndexReader
{
public:
    MergeTreeProjectionIndexReader(
        ProjectionIndexReaderByName projection_index_readers_,
        size_t min_rows_for_concurrent_read_,
        size_t min_bytes_for_concurrent_read_,
        size_t min_read_task_size_);

    /// The number of threads that may read the projection parts of one part. Set once, while the pipeline is built.
    void setMaxThreadsPerPart(size_t value) { max_threads_per_part = value; }
    [[nodiscard]] size_t maxThreadsPerPart() const { return max_threads_per_part; }

    ProjectionIndexBitmapPtr read(const RangesInDataParts & projection_parts, ProjectionIndexReadSharing & sharing);

    void cancel() noexcept;

private:
    ProjectionIndexBitmapPtr readProjectionPart(
        SingleProjectionIndexReader & reader, const RangesInDataPart & ranges, ProjectionIndexReadSharing & sharing) const;

    ProjectionIndexReaderByName projection_index_readers;
    const size_t min_rows_for_concurrent_read;
    const size_t min_bytes_for_concurrent_read;
    const size_t min_read_task_size;
    size_t max_threads_per_part = 1;
};

using MergeTreeProjectionIndexReaderPtr = std::shared_ptr<MergeTreeProjectionIndexReader>;

class MergeTreeIndexGranularity;

struct MergeTreeIndexReadResult
{
    SkipIndexReadResultPtr skip_index_read_result;
    ProjectionIndexBitmapPtr projection_index_read_result;

    /// Whether index read result is useful and marks can be skipped.
    [[nodiscard]] bool canSkipAnyMark() const;

    /// Like `canSkipAnyMark`, but leaving out the granules skipped by the primary key against a top-K threshold.
    [[nodiscard]] bool canSkipAnyMarkBesidesTopKPrimaryKey() const;

    /// Whether all rows of the granule are filtered out by the present index read results.
    [[nodiscard]] bool canSkipMark(size_t mark, const MergeTreeIndexGranularity & index_granularity) const;
};

using MergeTreeIndexReadResultPtr = std::shared_ptr<MergeTreeIndexReadResult>;

/// A pool structure for reading and building filters from MergeTree indexes. This pool coordinates the parallel
/// execution of index reading tasks, and it is responsible for building and sharing the result across MergeTree read
/// tasks from the same data part.
///
/// Key Responsibilities:
/// - Serves as the unified access point for reading index data in a multi-threaded environment.
/// - Lazily builds the MergeTreeIndexReadResult for a part on-demand, ensuring that only one thread performs
///   the construction, while the others wait for the result via shared futures, or help read its projection indexes.
/// - Stores granule filters in a shared registry keyed by data part identity (raw pointer),
///   allowing concurrent tasks to reuse the result efficiently.
/// - Handles cleanup of granule filters once the last read task for a part completes, releasing associated resources.
class MergeTreeIndexReadResultPool
{
public:
    MergeTreeIndexReadResultPool(
        MergeTreeSkipIndexReaderPtr skip_index_reader_, MergeTreeProjectionIndexReaderPtr projection_index_reader_);

    /// Holds a shared future to a lazily built MergeTreeIndexReadResult.
    /// This enables concurrent consumers to wait on a single computation.
    struct IndexReadResultEntry
    {
        std::shared_ptr<std::promise<MergeTreeIndexReadResultPtr>> promise;
        std::shared_future<MergeTreeIndexReadResultPtr> future;
        /// Set whenever there is a projection index reader.
        std::shared_ptr<ProjectionIndexReadSharing> sharing;
        /// The value of `future` once it is set, unless the result may have to be built again with the JOIN runtime filters.
        MergeTreeIndexReadResultPtr result;

        explicit IndexReadResultEntry(std::shared_ptr<ProjectionIndexReadSharing> sharing_)
            : promise(std::make_shared<std::promise<MergeTreeIndexReadResultPtr>>())
            , future(promise->get_future().share())
            , sharing(std::move(sharing_))
        {
        }
    };

    /// Lazily constructs and caches the MergeTreeIndexReadResult for a given data part. If it is already being built by
    /// another thread, waits for its result. Throws if the builder fails. A result built before the JOIN runtime filters
    /// were ready is built again once they are, for the tasks of the part that start after that.
    ///
    /// This map is keyed by `part_index_in_query`, which is unique and stable for the query.
    MergeTreeIndexReadResultPtr getOrBuildIndexReadResult(
        size_t part_index,
        const MergeTreeDataPartInfoForReaderPtr & part_info,
        const SkipIndexReadInput & input,
        const RangesInDataParts & projection_parts,
        const StorageMetadataPtr & metadata_snapshot,
        const NameSet & all_updated_columns,
        const NameSet & value_updated_columns);

    /// Cleans up the cached MergeTreeIndexReadResult for a given part if it exists.
    /// Should be called when the last task for the part has finished.
    void clear(size_t part_index);

    /// Builds the skip-index result of `input` alone, in the calling thread, and keeps nothing: for a read whose tasks
    /// each evaluate the skip indexes over their own ranges (see `MergeTreeIndexBuildContext::evaluate_skip_indexes_per_task`).
    MergeTreeIndexReadResultPtr buildSkipIndexReadResult(
        const MergeTreeDataPartInfoForReaderPtr & part_info,
        const SkipIndexReadInput & input,
        const StorageMetadataPtr & metadata_snapshot,
        const NameSet & all_updated_columns,
        const NameSet & value_updated_columns,
        SkipIndexReadersOfPart * readers_of_part) const;

    /// Whether index read results may include a skip index part (for any part of the query).
    bool hasSkipIndexReader() const { return skip_index_reader != nullptr; }

    /// See `MergeTreeSkipIndexReader::getMaxGranularityOfSkipIndexes`; 0 also with a projection index.
    size_t getMaxGranularityOfSkipIndexes() const
    {
        return skip_index_reader && !projection_index_reader ? skip_index_reader->getMaxGranularityOfSkipIndexes() : 0;
    }

    /// Whether index read results depend on JOIN runtime filters (see `MergeTreeSkipIndexReader::hasRuntimeFilters`).
    bool hasRuntimeFilters() const { return skip_index_reader && skip_index_reader->hasRuntimeFilters(); }

    void cancel() noexcept;

private:
    void keepBuiltResult(
        size_t part_index, const std::shared_ptr<std::promise<MergeTreeIndexReadResultPtr>> & promise, const MergeTreeIndexReadResultPtr & result);

    MergeTreeSkipIndexReaderPtr skip_index_reader;
    MergeTreeProjectionIndexReaderPtr projection_index_reader;

    /// Stores MergeTreeIndexReadResult instances per part to avoid redundant construction.
    std::unordered_map<size_t, IndexReadResultEntry> index_read_result_registry;
    SharedMutex index_read_result_registry_mutex;

    LoggerPtr log;
};

using MergeTreeIndexReadResultPoolPtr = std::shared_ptr<MergeTreeIndexReadResultPool>;

}
