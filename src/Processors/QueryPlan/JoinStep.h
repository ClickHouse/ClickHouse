#pragma once

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/JoinEstimation.h>
#include <Processors/QueryPlan/PhysicalJoinDescription.h>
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
///
/// Holds the description of the join and the selected algorithm, but not the `IJoin`: it is made when the
/// pipeline is built, so the plan can be changed, copied or dropped without a join that has a state.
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
        PhysicalJoinDescription description_,
        SelectedJoinAlgorithm algorithm_,
        size_t max_block_size_,
        size_t min_block_size_rows_,
        size_t min_block_size_bytes_,
        size_t max_streams_,
        NameSet required_output_);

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

    [[nodiscard]] const PhysicalJoinDescription & getDescription() const { return description; }
    [[nodiscard]] const SelectedJoinAlgorithm & getAlgorithm() const { return algorithm; }
    /// The traits take `keepLeftPipelineInOrder` into account.
    [[nodiscard]] const JoinAlgorithmTraits & getAlgorithmTraits() const { return algorithm_traits; }

    void setLogicalJoinInfo(LogicalJoinInfo && logical_join_info);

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
    /// `JoinAlgorithmTraits::can_preserve_left_block_order` first.
    void keepLeftPipelineInOrder(bool disable_squashing = false);

    /// Keeps only the left pipe layout (`LeftPipelineOrder::KeepLayout`), without any requirement
    /// on the join itself. Does not downgrade an already required order.
    void keepLeftPipelineLayout();

    /// See `IJoin::setEnableLazyColumnsIndexing`.
    void enableLazyColumnsIndexing() { lazy_columns_indexing = true; }

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    [[nodiscard]] const JoinEstimation & getEstimation() const { return estimation; }
    [[nodiscard]] UInt64 getClusterId() const { return cluster_id; }
    [[nodiscard]] size_t getMaxBlockSize() const { return max_block_size; }
    [[nodiscard]] size_t getMaxStreams() const { return max_streams; }

private:
    void updateOutputHeader() override;

    /// Applies the requirements of the plan which change the traits of the join.
    void applyPlanRequirements(IJoin & join) const;

    /// Header that expected to be returned from IJoin
    SharedHeader join_algorithm_header;
    String join_readable_relation_name;

    PhysicalJoinDescription description;
    SelectedJoinAlgorithm algorithm;
    JoinAlgorithmTraits algorithm_traits;

    /// The join of the pipeline built from this step, for `makeAnalyzer`. Not set before `updatePipeline`.
    JoinPtr executed_join;

    JoinEstimation estimation;
    UInt64 cluster_id = 0;
    size_t max_block_size;
    size_t min_block_size_rows;
    size_t min_block_size_bytes;
    size_t max_streams;

    const NameSet required_output;
    JoinLocality locality = JoinLocality::Unspecified;
    LeftPipelineOrder left_pipeline_order = LeftPipelineOrder::None;
    bool lazy_columns_indexing = false;

    /// See enableSealGatedProbeReading.
    std::optional<String> seal_gate;

    /// Runtime filters were installed for this join, see `clone`.
    bool has_runtime_filters = false;

public:
    PrimaryKeySharding primary_key_sharding;
};

/// Special step for the case when there is nothing to build: the right side is a table with the `Join` engine or a
/// key-value storage, such as a dictionary. The step has only the left input.
///
/// Like `JoinStep`, it makes the `IJoin` when the pipeline is built. The lock of a table with the `Join` engine is in the
/// description, so the hash table is the same as when the join was planned.
///
/// Does not implement `clone`: the plan of the join before its conversion cannot be cloned either, see
/// `JoinStepLogicalLookup`. `IN`-subquery plans with this step take the destructive fallback in
/// `FutureSetFromSubquery::buildOrderedSetInplace`.
class FilledJoinStep : public ITransformingStep
{
public:
    FilledJoinStep(const SharedHeader & input_header_, PhysicalJoinDescription description_, SelectedJoinAlgorithm algorithm_);

    [[nodiscard]] String getName() const override { return "FilledJoin"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const PhysicalJoinDescription & getDescription() const { return description; }
    [[nodiscard]] const JoinAlgorithmTraits & getAlgorithmTraits() const { return algorithm_traits; }

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

private:
    /// The prototype gives the header and the traits, it is not kept.
    FilledJoinStep(
        const SharedHeader & input_header_,
        PhysicalJoinDescription description_,
        SelectedJoinAlgorithm algorithm_,
        const JoinPtr & prototype);

    void updateOutputHeader() override;

    PhysicalJoinDescription description;
    SelectedJoinAlgorithm algorithm;
    JoinAlgorithmTraits algorithm_traits;

    /// The join of the pipeline built from this step, for `makeAnalyzer`. Not set before `transformPipeline`.
    JoinPtr executed_join;
};

}
