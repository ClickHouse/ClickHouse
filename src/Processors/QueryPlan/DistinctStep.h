#pragma once
#include <Core/ColumnNumbers.h>
#include <Core/Defines.h>
#include <Core/SortDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>
#include <base/types.h>

namespace DB
{

struct Settings;

/// Whether adding a hashing preliminary DISTINCT can pay off, given the effective number of threads the
/// caller has already resolved. Such a step deduplicates each stream on its own so that the final,
/// single-stream DISTINCT has fewer rows left to merge, which takes a second stream to be worth
/// anything: at one thread it only hashes every row a second time.
bool preliminaryDistinctIsUseful(size_t max_threads);

/// Execute DISTINCT for specified columns.
class DistinctStep : public ITransformingStep
{
public:
    struct Settings
    {
        /// Restrictions on the maximum size of the `DISTINCT` set.
        SizeLimits set_size_limits;

        UInt64 max_block_size = DEFAULT_BLOCK_SIZE;
        UInt64 prefer_external_sort_block_bytes = DEFAULT_BLOCK_SIZE * 256;

        /// The pipeline combines these thresholds into the smaller enabled spill trigger.
        /// Setting both to zero disables threshold-triggered spilling; the scheduler may still request it.
        UInt64 max_bytes_before_external_distinct = 0;
        double max_bytes_ratio_before_external_distinct = 0.;

        /// Internal steps serialize these settings even when spilling is disabled. Defaults match the
        /// query settings, including the required nonzero buffer size.
        size_t max_external_merge_fan_in = 64;
        size_t min_free_disk_space = 0;
        String temporary_files_codec = "LZ4";
        UInt64 temporary_files_buffer_size = DBMS_DEFAULT_BUFFER_SIZE;

        /// Disables external `DISTINCT` for internal operations, such as merge deduplication, that do
        /// not use query settings or query memory tracking.
        Settings() = default;
        explicit Settings(const DB::Settings & settings_);
        explicit Settings(const QueryPlanSerializationSettings & settings_);

        void updatePlanSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const;
    };

    DistinctStep(
        const SharedHeader & input_header_,
        Settings settings_,
        UInt64 limit_hint_,
        const Names & columns_,
        /// If enabled, execute the `DISTINCT` for separate streams, otherwise for merged streams. The
        /// per-stream deduplication is best-effort: duplicates from different streams pass through it
        /// in any case, so a deduplicating consumer must follow, and on mostly-unique input the
        /// transform may abandon deduplication entirely (see `allow_preliminary_distinct_abandoning`).
        bool pre_distinct_,
        UInt64 set_limit_for_enabling_bloom_filter_ = 0,
        UInt64 bloom_filter_bytes_ = 0,
        Float64 pass_ratio_threshold_for_disabling_bloom_filter_ = 0,
        Float64 max_ratio_of_set_bits_in_bloom_filter_ = 0);

    [[nodiscard]] String getName() const override { return "Distinct"; }

    /// Positions of the `DISTINCT` columns in the input header, and their names there. Empty means all columns.
    [[nodiscard]] const ColumnNumbers & getColumnPositions() const { return columns; }
    [[nodiscard]] Names getColumnNames() const;

    [[nodiscard]] String getSerializationName() const override { return pre_distinct ? "PreDistinct" : "Distinct"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & format_settings) const override;

    [[nodiscard]] bool isPreliminary() const { return pre_distinct; }

    [[nodiscard]] UInt64 getSetLimitForEnablingBloomFilter() const { return set_limit_for_enabling_bloom_filter; }
    [[nodiscard]] UInt64 getBloomFilterBytes() const { return bloom_filter_bytes; }
    [[nodiscard]] Float64 getBloomFilterPassRatioThreshold() const { return pass_ratio_threshold_for_disabling_bloom_filter; }
    [[nodiscard]] Float64 getBloomFilterMaxRatioSetBits() const { return max_ratio_of_set_bits_in_bloom_filter; }

    [[nodiscard]] UInt64 getLimitHint() const { return limit_hint; }
    void updateLimitHint(UInt64 hint);

    void serializeSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx, bool pre_distinct_);
    static QueryPlanStepPtr deserializeNormal(Deserialization & ctx);
    static QueryPlanStepPtr deserializePre(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] const Settings & getSettings() const { return settings; }

    void applyOrder(const SortDescription & sort_desc);
    [[nodiscard]] SortDescription getSortDescription() const override;
    [[nodiscard]] const PositionalSortDescription & getPositionalSortDescription() const { return distinct_sort_desc; }

    /// Each input stream contains a disjoint set of the DISTINCT key values (e.g. because each stream
    /// corresponds to a separate partition and the partition key is a function of the DISTINCT columns).
    /// In that case the final DISTINCT can deduplicate every stream independently and skip merging them
    /// into a single stream.
    void skipStreamMerging() { skip_stream_merging = true; }

    /// The step must return the rows in their input order: it runs above the `ORDER BY` sorting of its
    /// query (set by the planners), or the optimizer propagates a global order through it, which the steps
    /// above may rely on (set by the `applyOrder` optimization). The in-memory `DISTINCT` keeps the order
    /// by construction; a spilling one restores it after merging its runs (see
    /// `ExternalDistinctTransform`).
    void preserveInputOrder() { preserve_input_order = true; }
    [[nodiscard]] bool preservesInputOrder() const { return preserve_input_order; }

    /// Allow final deduplication to run in parallel by partitioning streams by the hash of the `DISTINCT`
    /// columns. Input-order requirements and sorted deduplication take precedence.
    void enableParallelDistinct() { parallel_distinct = true; }

    /// Merge the small output chunks of a preliminary step before a parallel final step scatters them (see
    /// `DistinctTransform`). The transform bounds the delay by the input rows it consumes, so this is enabled
    /// only when the input comes straight from a read and cannot stall behind a step that suppresses rows.
    /// This affects only performance, so it is not serialized.
    void coalesceOutput() { coalesce_output = true; }

    /// The input rows are already distinct, so the step only enforces the limit on rows, with the rows it passes as the
    /// set.
    void skipDeduplication() { skip_deduplication = true; }
    [[nodiscard]] bool isDeduplicationSkipped() const { return skip_deduplication; }

    /// The step removes the duplicates of the join that executes `EXCEPT DISTINCT`, over all of its columns. It is needed
    /// only when the join stays LEFT ANTI after optimization.
    void markDeduplicatesExceptJoin() { deduplicates_except_join = true; }
    [[nodiscard]] bool deduplicatesExceptJoin() const { return deduplicates_except_join; }

private:
    void updateOutputHeader() override;

    /// Partition by the hash of the `DISTINCT` keys when there are multiple streams, threads, and
    /// non-constant keys. Return whether partitioning was applied; otherwise leave the pipeline intact.
    bool tryScatterStreams(QueryPipelineBuilder & pipeline) const;

    Settings settings;
    UInt64 limit_hint;
    ColumnNumbers columns;
    bool pre_distinct;
    PositionalSortDescription distinct_sort_desc;
    bool skip_stream_merging = false;
    bool parallel_distinct = false;
    bool preserve_input_order = false;
    bool coalesce_output = false;

    UInt64 set_limit_for_enabling_bloom_filter;
    UInt64 bloom_filter_bytes;
    Float64 pass_ratio_threshold_for_disabling_bloom_filter;
    Float64 max_ratio_of_set_bits_in_bloom_filter;
    bool skip_deduplication = false;
    bool deduplicates_except_join = false;
};

}
