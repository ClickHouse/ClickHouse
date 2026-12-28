#pragma once

#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

class LazilyReadFromObjectStorage;
struct LazyObjectStorageFileRegistry;
using LazyObjectStorageFileRegistryPtr = std::shared_ptr<LazyObjectStorageFileRegistry>;
struct ObjectStorageTopKQueryConditionCacheKey;
struct DeferredObjectSplit;

class ReadFromObjectStorageStep : public SourceStepWithFilter
{
public:
    ReadFromObjectStorageStep(
        const StorageID & storage_id_,
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        const Names & columns_to_read,
        const NamesAndTypesList & virtual_columns_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const std::optional<DB::FormatSettings> & format_settings_,
        bool distributed_processing_,
        ReadFromFormatInfo info_,
        bool need_only_count_,
        ContextPtr context_,
        size_t max_block_size_,
        size_t num_streams_);

    static constexpr auto STEP_NAME = "ReadFromObjectStorage";

    std::string getName() const override { return STEP_NAME; }

    StorageMetadataPtr getStorageMetadata() const { return storage_snapshot->metadata; }
    const StorageID & getStorageID() const { return storage_id; }

    /// Rows of this read estimated from the data lake metadata, pruned by the step's filter. nullptr when the storage gives
    /// no estimate and with distributed processing.
    std::shared_ptr<const DataLakeReadEstimate> getOrCreateDataLakeReadEstimate() const;

    void applyFilters(ActionDAGNodes added_filter_nodes) override;
    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override;
    bool canUpdatePrewhereInfoMultipleTimes() const override { return false; }

    /// Removes only the PREWHERE inputs that the steps above do not use, and never for a data lake.
    /// A file that gets its PREWHERE after the format (a format without PREWHERE) still reads them:
    /// `StorageObjectStorageSource::createReader` adds the inputs of such a PREWHERE to the header of the format.
    bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    /// TopN dynamic filtering: only the Parquet reader consumes `FormatFilterInfo::top_k_filter`,
    /// and only for a sort column it physically reads from the file. Whether a particular file may
    /// apply it is decided per file by `StorageObjectStorageSource` (data lake schema evolution and
    /// identity partitions rewrite the values the reader returns).
    bool supportsTopKDynamicFilter(const ColumnWithTypeAndName & sort_column) const override;
    void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> info_) override { top_k_filter = std::move(info_); }
    bool supportsTopKStatisticsOnlyFilter() const override { return true; }
    bool isSelectedForTopKFilterOptimization() const { return top_k_filter != nullptr; }
    /// A filter above the read whose contents the key does not cover (a join runtime filter) changes the
    /// threshold of the TopN filter, so the read must neither consult nor write the TopK cache entries.
    void disableTopKQueryConditionCache() { allow_top_k_query_condition_cache = false; }

    bool supportsMinMaxFromStatistics() const override;
    void setMinMaxFromStatistics() override { read_min_max_from_statistics = true; }
    bool canSkipDataByFilterOn(const ColumnWithTypeAndName & column) const override;

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    QueryPlanStepPtr clone() const override;
#if CLICKHOUSE_CLOUD
    /// In distributed query plan, this step will be executed in a distributed manner - shards will be read in parallel.
    void setDistributedRead(size_t bucket_count);
    Strings getShardsForDistributedRead() const;

    bool isSerializable() const override { return true; }
    void serialize(Serialization & ctx) const override;
    static std::unique_ptr<IQueryPlanStep> deserialize(Deserialization & ctx);
#endif

    /// Returns true only if the pipeline will deliver one sorted run per output port. Decides
    /// everything here: it runs during optimization, and the caller drops the sorting step on true.
    bool requestReadingInOrder(int direction, const QueryPlanOptimizationSettings & optimization_settings);

    void setParallelizeOutputAfterReading(bool value) { parallelize_output_after_reading = value; }

    // The name of the returned type is misleading, this order has nothing in common with the corresponding SELECT query
    // and is taken from the storage metadata.
    InputOrderInfoPtr getDataOrder() const;

    /// Lazy materialization support (see optimizeLazyMaterialization2).
    bool canUseLazyMaterialization() const;

    /// Reduces the set of columns this step reads to `required_names` (plus the columns the
    /// PREWHERE / row-level filter needs, virtual columns and hive partition columns), makes the
    /// step append a `__global_row_index` column to the output, and returns a step that lazily
    /// reads the removed columns. Returns nullptr if there is nothing to defer.
    std::unique_ptr<LazilyReadFromObjectStorage> keepOnlyRequiredColumnsAndCreateLazyReadStep(const NameSet & required_names);
    /// The columns `keepOnlyRequiredColumnsAndCreateLazyReadStep` would move to the lazy read, without moving
    /// them.
    NameSet getLazilyReadColumns(const NameSet & required_names) const;

    LazyObjectStorageFileRegistryPtr getLazyRowIndexRegistry() const { return lazy_row_index_registry; }

    /// Registers a JOIN runtime filter on a column that every row of this read passes.
    void addJoinRuntimeFilterIndexAnalysisOnDataRead(const RuntimeFilterIndexAnalysisDescriptor & descriptor);

private:
    /// What the main read keeps besides `required_names` when columns are split off.
    NameSet getNamesToKeepInMainRead(const NameSet & required_names) const;

    StorageID storage_id;
    ObjectStoragePtr object_storage;
    StorageObjectStorageConfigurationPtr configuration;
    std::shared_ptr<IObjectIterator> iterator_wrapper;
    /// The metadata `iterator_wrapper` was created with: for a data lake, it always has the table state
    /// (see `StorageObjectStorageSource::ensureDataLakeTableState`).
    StorageMetadataPtr iterator_metadata;

    RuntimeFilterIndexAnalysisDescriptors join_runtime_filters_for_file_pruning;
    /// Built from `join_runtime_filters_for_file_pruning` by `createIterator`, for the file iterator.
    std::shared_ptr<const RuntimeFilterPruningPredicate> join_runtime_filter_predicate;
    /// Its subset on the keys the format returns unchanged, for the format.
    std::shared_ptr<const RuntimeFilterPruningPredicate> format_join_runtime_filter_predicate;

    /// Memoized `getOrCreateDataLakeReadEstimate`, which walks the manifests; reset when the filter changes.
    /// A storage without an estimate returns nullptr without any work, so nullptr is not memoized.
    mutable std::shared_ptr<const DataLakeReadEstimate> data_lake_read_estimate;

    /// Lazy materialization: set iff keepOnlyRequiredColumnsAndCreateLazyReadStep was called.
    LazyObjectStorageFileRegistryPtr lazy_row_index_registry;

    ReadFromFormatInfo info;
    const NamesAndTypesList virtual_columns;
    /// Not const: the in-order path pins Parquet's preserve_order, which is what makes a single
    /// file a sorted run at all.
    std::optional<DB::FormatSettings> format_settings;
    const bool need_only_count;
    const size_t max_block_size;
    size_t num_streams;
    const size_t max_num_streams;
    const bool distributed_processing;
    std::shared_ptr<const FormatTopKFilterInfo> top_k_filter;
    bool read_min_max_from_statistics = false;
    bool allow_top_k_query_condition_cache = true;
    /// The table's answer, from its own format settings: `format_settings` may be changed for the data lake reader.
    bool parallelize_output_after_reading = true;

    /// Set by a successful requestReadingInOrder. `read_in_order_files` is the file list
    /// enumerated there, so initializePipeline consumes it instead of re-deciding.
    /// `read_in_order_attempted` keeps the enumeration, which consumes the iterator, single-shot.
    bool read_in_order_attempted = false;
    bool read_in_order = false;
    ObjectInfos read_in_order_files;
#if CLICKHOUSE_CLOUD
    /// This is set when this step is part of a distributed query plan and it will be executed in a distributed manner.
    /// "bucket_id" task parameter will be used to determine what part of the data to read.
    size_t distributed_read_bucket_count = 0;

    std::optional<size_t> total_buckets;
    std::optional<size_t> our_bucket;
#endif

    void createIterator();
    /// Returns the iterator that splits a single object into buckets for `num_sources` sources on the first read, or nullptr.
    std::shared_ptr<DeferredObjectSplit> tryDeferSplitSingleObject(const FormatFilterInfoPtr & format_filter_info, size_t num_sources);

    /// The estimate of a read of plain Parquet files from their footers, see the setting `use_parquet_metadata_statistics`.
    std::optional<DataLakeReadEstimate> estimatePlainParquetRead() const;

    std::shared_ptr<ObjectStorageTopKQueryConditionCacheKey> makeTopKQueryConditionCacheKey() const;

    /// Whether every read of an object is pinned to the generation (`ETag`) the object had when it was listed.
    bool isReadPinnedToListedGeneration() const;

    [[nodiscard]] bool sortingKeyIsComputableFromSourceHeader() const;
    Pipe buildInOrderPipe(
        const ContextPtr & local_context,
        const FormatFilterInfoPtr & format_filter_info,
        const std::shared_ptr<const ObjectStorageTopKQueryConditionCacheKey> & top_k_query_condition_cache_key);
};

}
