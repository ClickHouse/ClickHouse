#pragma once
#include <Core/Defines.h>
#include <Core/SortDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

struct Settings;

/// Executes LIMIT BY for specified columns. See LimitByTransform.
class LimitByStep : public ITransformingStep
{
public:
    struct Settings
    {
        UInt64 max_block_size = DEFAULT_BLOCK_SIZE;
        UInt64 prefer_external_sort_block_bytes = DEFAULT_BLOCK_SIZE * 256;

        /// The pipeline combines these thresholds into the smaller enabled spill trigger.
        /// Setting both to zero disables threshold-triggered spilling; the scheduler may still request it.
        UInt64 max_bytes_before_external_limit_by = 0;
        double max_bytes_ratio_before_external_limit_by = 0.;

        /// Internal steps serialize these settings through `updatePlanSettings` even when both thresholds
        /// are zero. Defaults match the query settings, including the required nonzero buffer size.
        size_t max_external_merge_fan_in = 64;
        size_t min_free_disk_space = 0;
        String temporary_files_codec = "LZ4";
        UInt64 temporary_files_buffer_size = DBMS_DEFAULT_BUFFER_SIZE;

        Settings() = default;
        explicit Settings(const DB::Settings & settings_);
        explicit Settings(const QueryPlanSerializationSettings & settings_);

        /// For an internal step that the query did not write, such as the `LIMIT BY` of a decorrelated
        /// subquery: both thresholds stay at zero, but the block sizes and the temporary file settings come
        /// from the query, because the memory scheduler can still make such a step spill. A spill keeps the
        /// same rows of each group as processing in memory.
        static Settings forInternalStep(const DB::Settings & settings_);

        void updatePlanSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const;
    };

    explicit LimitByStep(
            const SharedHeader & input_header_,
            Settings settings_,
            size_t group_length_, size_t group_offset_, Names columns_, bool always_read_till_end_ = false);

    [[nodiscard]] String getName() const override { return "LimitBy"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    void serializeSettings(QueryPlanSerializationSettings & plan_settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] size_t getGroupLength() const { return group_length; }
    [[nodiscard]] size_t getGroupOffset() const { return group_offset; }
    [[nodiscard]] const Names & getColumns() const { return columns; }
    [[nodiscard]] bool alwaysReadTillEnd() const { return always_read_till_end; }

    void applyOrder(const SortDescription & sort_description);

    /// Whether the step may run on several threads by scattering its rows by the hash of the `LIMIT BY`
    /// keys. The scatter makes the streams disjoint, but changes the order of the rows, which an input-order
    /// requirement forbids. Execution in the order of the keys needs the rows of a group to stay contiguous,
    /// so it keeps the first rows of every group on each sorted stream and scatters only these.
    [[nodiscard]] bool canRunInParallel() const { return !preservesInputOrder(); }

    /// Allow the step to run on several threads by scattering its rows by the hash of the `LIMIT BY` keys.
    /// The caller guarantees that `canRunInParallel` holds, and that no later optimization gives the step an
    /// input order to keep.
    void enableParallelLimitBy() { parallel_limit_by = true; }

    /// Let a parallel `LIMIT BY` hold back the rows that reach the scatter, so that it scatters them in
    /// larger pieces: the scatter itself holds them for unordered input (see
    /// `ScatterByPartitionTransform::createForGroupLimit`), and the sorted transform of every stream for
    /// input in the order of the keys. Both bound the delay by the input rows that they consume, so this is
    /// enabled only when the input comes straight from a read and cannot stall behind a step that suppresses
    /// rows, and nothing is held back from an input that may never end (see `QueryPipelineBuilder::isUnbounded`).
    /// This affects only performance then, so it is not serialized.
    void coalesceBeforeScatter() { coalesce_before_scatter = true; }

    /// Skip the resize-to-one-stream and limit every input stream on its own. Set when the streams carry
    /// disjoint sets of groups, so no `LIMIT BY` group spans two streams: table partitions read one per
    /// stream (`optimizeLimitByPerPartition` and `applyStreamDisjointness`), or a sorting partitioned by the
    /// `LIMIT BY` keys (`partitionSortingForLimitBy`).
    void skipStreamMerging() { skip_stream_merging = true; }

    /// The step must return the rows in their input order, which `input_order_` describes: it runs above the
    /// `ORDER BY` sorting or the `SHUFFLE` of its query (set by the planners), or the optimizer propagates a
    /// global order through it, which the steps above may rely on (set by the `applyOrder` optimization). The
    /// in-memory `LIMIT BY` keeps the order by construction; a spilling one sorts the rows returned after
    /// spilling back into it (see `ExternalLimitByTransform`): by the columns of `input_order_` when the spilled
    /// rows carry them all, and by arrival numbers otherwise. For `SHUFFLE`, `input_order_` names its internal
    /// key column (`ShuffleStep::internal_key_column_name`), which only the rows of a distributed query carry, so
    /// arrival numbers restore the order of a local one. Without an input order, the order has no meaning, so a
    /// spilling `LIMIT BY` may keep any rows of a group that fit its window, and returns them grouped by key.
    void preserveInputOrder(SortDescription input_order_) { input_order = std::move(input_order_); }
    [[nodiscard]] bool preservesInputOrder() const { return !input_order.empty(); }

    /// Makes the step read `input_header_`, in which the `LIMIT BY` columns are named `columns_` and the rows
    /// arrive in the order `input_order_`. The optimizer uses it to run the step on the input of the
    /// expression that computed its input, which passes the `LIMIT BY` columns through, possibly renamed, or
    /// has them computed before the sorting (see `partitionSortingForLimitBy`).
    void updateInput(SharedHeader input_header_, Names columns_, SortDescription input_order_);

    /// Only the first `hint` rows of the output are read, by a `LIMIT` above the step (set by the
    /// `limitPushDown` optimization). A spilling `LIMIT BY` stops once its result has that many rows, and
    /// restores the input order of only that many rows after a spill. Zero disables the hint; of two hints,
    /// the smaller applies.
    void updateLimitHint(UInt64 hint);
    [[nodiscard]] UInt64 getLimitHint() const { return limit_hint; }

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    /// Whether the scatter of a parallel `LIMIT BY` uses a `RecentKeysFilter` to drop the rows of a key after
    /// its first rows on a stream. It does so for streams that are neither disjoint nor sorted by the keys,
    /// when the filter supports the keys and the window. The pipeline and `EXPLAIN` both take it from here,
    /// so they agree.
    [[nodiscard]] bool recentKeysFilterInScatter() const;

    Settings settings;

    size_t group_length;
    size_t group_offset;

    Names columns;

    bool always_read_till_end = false;

    SortDescription sorted_columns_descr;

    bool skip_stream_merging = false;
    bool parallel_limit_by = false;
    bool coalesce_before_scatter = false;
    /// The order that the output must keep; empty when the order has no meaning.
    SortDescription input_order;
    /// The step was read at step version 0, which predates `input_order`, so its empty order does not show
    /// that the order has no meaning. See `transformPipeline`.
    bool input_order_unknown = false;
    UInt64 limit_hint = 0;
};

}
