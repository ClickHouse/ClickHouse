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

struct JoinSpec;
using JoinSpecPtr = std::shared_ptr<const JoinSpec>;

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
        bool use_join_disjunctions_push_down_ = false,
        JoinSpecPtr join_spec_ = nullptr);

    [[nodiscard]] String getName() const override { return "Join"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &) override;

    /// A JoinStep never reads, so it has no meaningful input-byte stats of its own;
    /// also it is not clear whether a Join is ever the top of a replicas plan,
    /// i.e. not followed by an ExpressionStep.
    /// Output-byte collection is nevertheless supported here for completeness.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

    void describePipeline(FormatSettings & settings) const override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] const JoinPtr & getJoin() const { return join; }
    [[nodiscard]] const JoinSpecPtr & getJoinSpec() const { return join_spec; }
    /// `join_spec_` describes `join_`, as in the constructor.
    void setJoin(JoinPtr join_, JoinSpecPtr join_spec_);
    void setLogicalJoinInfo(LogicalJoinInfo && logical_join_info);
    [[nodiscard]] bool allowPushDownToRight() const;

    struct PrimaryKeyNamesPair
    {
        std::string lhs_name;
        std::string rhs_name;
    };

    struct PrimaryKeySharding : VectorWithMemoryTracking<PrimaryKeyNamesPair>
    {
        bool is_reverse_order = false;

        /// The number of streams of each shard in both inputs. Empty: every shard is one stream.
        VectorWithMemoryTracking<size_t> shard_streams;
    };

    /// Set names of PK columns for optimized for JOIN sharder by PK ranges.
    /// Names are required for EXPLAIN only.
    void enableJoinByLayers(PrimaryKeySharding sharding) { primary_key_sharding = std::move(sharding); }
    [[nodiscard]] bool isJoinByLayersEnabled() const { return !primary_key_sharding.empty(); }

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

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    [[nodiscard]] const JoinEstimation & getEstimation() const { return estimation; }
    [[nodiscard]] UInt64 getClusterId() const { return cluster_id; }
    [[nodiscard]] size_t getMaxBlockSize() const { return max_block_size; }
    [[nodiscard]] size_t getMaxStreams() const { return max_streams; }

private:
    void updateOutputHeader() override;

    /// The positions in the header of the algorithm of the columns that the step returns. Empty when they are all
    /// its columns in their order.
    [[nodiscard]] VectorWithMemoryTracking<size_t> getOutputPermutation(
        const Block & algorithm_header, const Block & left_header, const Block & right_header) const;

    /// Header that expected to be returned from IJoin
    SharedHeader join_algorithm_header;
    String join_readable_relation_name;

    JoinPtr join;
    /// The positions that the join reads in the input headers. Empty for a join with a prepared storage, and for a
    /// step that the lowering of a logical join did not build.
    JoinSpecPtr join_spec;
    JoinEstimation estimation;
    UInt64 cluster_id = 0;
    size_t max_block_size;
    size_t min_block_size_rows;
    size_t min_block_size_bytes;
    size_t max_streams;

    /// The names of the columns that the step returns when it has no specification.
    const NameSet required_output;
    SetWithMemoryTracking<size_t> columns_to_remove;
    JoinLocality locality = JoinLocality::Unspecified;
    LeftPipelineOrder left_pipeline_order = LeftPipelineOrder::None;
    bool use_join_disjunctions_push_down;
    bool disjunctions_optimization_applied = false;    /// Flag that indicates that disjunction optimization was already applied
    /// to prevent infinite optimization loop

    /// See enableSealGatedProbeReading.
    std::optional<String> seal_gate;

    /// Runtime filters were installed for this join, see `clone`.
    bool has_runtime_filters = false;

    bool has_private_labels = false;

public:
    /// Some names of the input headers are labels that the lowering of the logical join made for this step.
    /// A column below an input can have the spelling of a label, so a proof by names must not cross this step.
    [[nodiscard]] bool hasPrivateLabels() const { return has_private_labels; }
    void setHasPrivateLabels(bool value) { has_private_labels = value; }

    /// Check if disjunction optimization was already applied to this JoinStep
    [[nodiscard]] bool isDisjunctionsOptimizationApplied() const { return disjunctions_optimization_applied; }

    /// Mark that disjunction optimization has been applied to this JoinStep
    void setDisjunctionsOptimizationApplied(bool value) { disjunctions_optimization_applied = value; }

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
    FilledJoinStep(const SharedHeader & input_header_, JoinPtr join_, size_t max_block_size_, JoinSpecPtr join_spec_ = nullptr);

    [[nodiscard]] String getName() const override { return "FilledJoin"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const JoinPtr & getJoin() const { return join; }
    [[nodiscard]] const JoinSpecPtr & getJoinSpec() const { return join_spec; }

    [[nodiscard]] bool isDisjunctionsOptimizationApplied() const { return disjunctions_optimization_applied; }
    void setDisjunctionsOptimizationApplied(bool v) { disjunctions_optimization_applied = v; }

    /// See `JoinStep::hasPrivateLabels`.
    [[nodiscard]] bool hasPrivateLabels() const { return has_private_labels; }
    void setHasPrivateLabels(bool value) { has_private_labels = value; }

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

private:
    void updateOutputHeader() override;
    void checkOutputHeader() const;

    JoinPtr join;
    /// The step returns the columns of `outputs` in the order of the algorithm, and it can return more columns.
    JoinSpecPtr join_spec;
    size_t max_block_size;
    bool disjunctions_optimization_applied = false;
    bool has_private_labels = false;
};

}
