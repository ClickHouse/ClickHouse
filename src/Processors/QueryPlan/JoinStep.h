#pragma once

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/JoinEstimation.h>
#include <Core/Joins.h>

namespace DB
{

class IJoin;
using JoinPtr = std::shared_ptr<IJoin>;

struct LogicalJoinInfo
{
    String readable_relation_name;
    JoinEstimation estimation;
    JoinLocality locality{};
    UInt64 cluster_id = 0;
    /// See `JoinStepLogical::hasRuntimeFilters`.
    bool has_runtime_filters = false;
};

/// Join two data streams.
class JoinStep : public IQueryPlanStep
{
public:

    enum class JoinStage : size_t
    {
        Default = 0,
        Build = 1,
        Probe = 2,
    };

    JoinStep(
        const SharedHeader & left_header_,
        const SharedHeader & right_header_,
        JoinPtr join_,
        size_t max_block_size_,
        size_t min_block_size_rows_,
        size_t min_block_size_bytes_,
        size_t max_streams_,
        NameSet required_output_,
        bool use_new_analyzer_,
        bool use_join_disjunctions_push_down_ = false);

    [[nodiscard]] String getName() const override { return "Join"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &) override;

    /// A JoinStep never reads, so it has no meaningful input-byte stats of its own;
    /// also it is not clear whether a Join is ever the top of a replicas plan,
    /// i.e. not followed by an ExpressionStep.
    /// Output-byte collection is nevertheless supported here for completeness, but only on the
    /// analyzer path: `updatePipeline` appends the collector only there, so claiming support
    /// otherwise would silently report zero output bytes.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return use_new_analyzer; }

    void describePipeline(FormatSettings & settings) const override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] const JoinPtr & getJoin() const { return join; }
    void setJoin(JoinPtr join_, bool swap_streams_ = false);
    void setLogicalJoinInfo(LogicalJoinInfo && logical_join_info);
    [[nodiscard]] bool allowPushDownToRight() const;

    /// Swap automatically if not set, otherwise always or never, depending on the value
    std::optional<bool> swap_join_tables = false;

    struct PrimaryKeyNamesPair
    {
        std::string lhs_name;
        std::string rhs_name;
    };

    struct PrimaryKeySharding : VectorWithMemoryTracking<PrimaryKeyNamesPair>
    {
        bool is_reverse_order = false;
    };

    /// Set names of PK columns for optimized for JOIN sharder by PK ranges.
    /// Names are required for EXPLAIN only.
    void enableJoinByLayers(PrimaryKeySharding sharding) { primary_key_sharding = std::move(sharding); }
    [[nodiscard]] bool isJoinByLayersEnabled() const { return !primary_key_sharding.empty(); }
    /// Whether the left side of `getJoin()->getTableJoin()` is the second input of this step.
    [[nodiscard]] bool areInputsSwapped() const { return swap_streams; }

    /// Gate the probe-side reads on the build completion seal carrying the given runtime
    /// filter. Set by markSealGatedReading; not serialized (the key is per-plan-build).
    void enableSealGatedProbeReading(const String & runtime_filter_key) { seal_gate = runtime_filter_key; }

    /// What the query plan guarantees about the left input streams.
    enum class LeftPipelineOrder : uint8_t
    {
        None, /// The left pipe may be resized to max_streams.
        KeepLayout, /// The left streams are not resized in `joinPipelinesRightLeft`, e.g. to keep shards intact.
        KeepOrder, /// The layout is kept AND the join must emit the left rows in their original order.
    };

    /// The query plan REQUIRES the left stream's row order (`LeftPipelineOrder::KeepOrder`):
    /// keeps the left pipe layout, and asks the join to keep the left row order. Throws a logical
    /// error when the join cannot honor the request - the caller must check
    /// `IJoin::canPreserveLeftBlockOrder` first.
    void keepLeftPipelineInOrder(bool disable_squashing = false);

    /// Keeps only the left pipe layout (`LeftPipelineOrder::KeepLayout`), without any requirement
    /// on the join itself. Does not downgrade an already required order.
    void keepLeftPipelineLayout();

    [[nodiscard]] bool isOptimized() const { return optimized; }
    void setOptimized() { optimized = true; }

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    [[nodiscard]] const JoinEstimation & getEstimation() const { return estimation; }
    [[nodiscard]] UInt64 getClusterId() const { return cluster_id; }
    [[nodiscard]] size_t getMaxBlockSize() const { return max_block_size; }
    [[nodiscard]] size_t getMaxStreams() const { return max_streams; }

private:
    bool optimized = false;
    void updateOutputHeader() override;

    /// Header that expected to be returned from IJoin
    SharedHeader join_algorithm_header;
    String join_readable_relation_name;

    JoinPtr join;
    JoinEstimation estimation;
    UInt64 cluster_id = 0;
    size_t max_block_size;
    size_t min_block_size_rows;
    size_t min_block_size_bytes;
    size_t max_streams;

    const NameSet required_output;
    SetWithMemoryTracking<size_t> columns_to_remove;
    JoinLocality locality = JoinLocality::Unspecified;
    LeftPipelineOrder left_pipeline_order = LeftPipelineOrder::None;
    bool use_new_analyzer = false;
    bool use_join_disjunctions_push_down;
    bool disjunctions_optimization_applied = false;    /// Flag that indicates that disjunction optimization was already applied
    /// to prevent infinite optimization loop

    /// See enableSealGatedProbeReading.
    std::optional<String> seal_gate;

    /// Runtime filters were installed for this join, see `clone`.
    bool has_runtime_filters = false;

public:
    /// Check if disjunction optimization was already applied to this JoinStep
    [[nodiscard]] bool isDisjunctionsOptimizationApplied() const { return disjunctions_optimization_applied; }

    /// Mark that disjunction optimization has been applied to this JoinStep
    void setDisjunctionsOptimizationApplied(bool value) { disjunctions_optimization_applied = value; }

    bool swap_streams = false;
    [[nodiscard]] bool useJoinDisjunctionsPushDown() const { return use_join_disjunctions_push_down; }
    PrimaryKeySharding primary_key_sharding;
};

/// Special step for the case when Join is already filled.
/// For StorageJoin and Dictionary.
///
/// Intentionally does not implement `clone` (unlike `JoinStep`): `join` wraps state that is
/// already filled from the storage, and `IJoin::clone` constructs an empty join to be refilled
/// rather than copying the filled state, while sharing the pointer between two plans would let
/// two executions accumulate per-run lookup state (e.g. join-used flags of RIGHT/FULL joins).
/// `IN`-subquery plans with this step take the destructive fallback in
/// `FutureSetFromSubquery::buildOrderedSetInplace`.
class FilledJoinStep : public ITransformingStep
{
public:
    /// The minimal sizes are as of `JoinStep`: smaller blocks of the left side are squashed for a join that asks for it,
    /// see `IJoin::getLookupBatching`.
    FilledJoinStep(
        const SharedHeader & input_header_, JoinPtr join_, size_t max_block_size_,
        size_t min_block_size_rows_ = 0, size_t min_block_size_bytes_ = 0);

    [[nodiscard]] String getName() const override { return "FilledJoin"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const JoinPtr & getJoin() const { return join; }

    [[nodiscard]] bool isDisjunctionsOptimizationApplied() const { return disjunctions_optimization_applied; }
    void setDisjunctionsOptimizationApplied(bool v) { disjunctions_optimization_applied = v; }

    /// The query plan requires the row order of the left streams: as for `JoinStep`, they are neither squashed nor regrouped.
    void keepLeftPipelineInOrder();

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

private:
    void updateOutputHeader() override;

    JoinPtr join;
    size_t max_block_size;
    size_t min_block_size_rows;
    size_t min_block_size_bytes;
    bool disjunctions_optimization_applied = false;

    /// For a join that looks the left keys up in batches (`IJoin::getLookupBatching`): the key column, and the number
    /// of parts worth looking up in parallel, which the left blocks are split into by `ScatterByKeyRangesTransform`.
    std::optional<String> lookup_key;
    size_t max_parallel_lookups = 1;
};

}
