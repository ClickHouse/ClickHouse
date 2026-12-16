#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/RuntimeFilterBuildOptions.h>

#include <optional>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Implements a step that doesn't modify the data but builds a bloom filter from the values of the specified column.
/// This bloom filter is put into a per-query map and can be used with `filterContains` function.
/// This is used for filtering left side af a JOIN based on key values collected from the right side.
class BuildRuntimeFilterStep : public ITransformingStep
{
public:
    BuildRuntimeFilterStep(
        const SharedHeader & input_header_,
        String filter_column_name_,
        const DataTypePtr & filter_column_type_,
        String filter_name_,
        String filter_key_,
        RuntimeFilterBuildOptions build_options_);

    BuildRuntimeFilterStep(const BuildRuntimeFilterStep & other) = default;

    [[nodiscard]] String getName() const override { return "BuildRuntimeFilter"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    [[nodiscard]] const String & getFilterColumnName() const { return filter_column_name; }
    [[nodiscard]] const String & getFilterName() const { return filter_name; }
    [[nodiscard]] const String & getFilterKey() const { return filter_key; }
    [[nodiscard]] const DataTypePtr & getFilterColumnType() const { return filter_column_type; }
    [[nodiscard]] bool allowsNotExactFilter() const { return build_options.polarity == RuntimeFilterPolarity::Contains; }
    [[nodiscard]] const RuntimeFilterGeometry & getGeometry() const { return build_options.geometry; }
    void setGeometry(const RuntimeFilterGeometry & geometry_) { build_options.geometry = geometry_; }

    struct TreeExchange
    {
        String exchange_id;
        /// Ordered buckets of the build stage; a task's parent is `own index / fan_in`.
        Strings source_buckets;
        size_t fan_in = 0;
    };

    /// Sends the partial through a merge tree: each build task sends it once, to its parent merge task
    /// (see `TreeExchange::source_buckets`).
    void setTreeExchange(String exchange_id_, Strings source_buckets_, size_t fan_in_);

    [[nodiscard]] bool hasFilterExchanges() const { return tree_exchange.has_value(); }

    /// Every task of the join builds the filter from the broadcast right side and prunes its own left-side read with
    /// it. The step carries its key to the worker, which registers the filter it builds in the task's lookup.
    void setBuiltInEveryJoinTask() { built_in_every_join_task = true; }
    [[nodiscard]] bool isBuiltInEveryJoinTask() const { return built_in_every_join_task; }

    void setEstimatedBuildRows(std::optional<UInt64> estimated_build_rows_) { estimated_build_rows = estimated_build_rows_; }
    [[nodiscard]] std::optional<UInt64> getEstimatedBuildRows() const { return estimated_build_rows; }

    /// Make the built filter record its key values/range (see track_key_range). Called by plan
    /// optimizations whose pruning consumes them, e.g. markSealGatedReading.
    void enableKeyRangeTracking() { build_options.track_key_range = true; }
    [[nodiscard]] bool isKeyRangeTracked() const { return build_options.track_key_range; }

    /// Whether the completed filter is guaranteed to convert into a positive primary-key
    /// predicate (see buildRuntimeRangePredicate): positive containment semantics
    /// (an ANTI-join NOT-contains filter can never prune positively) and a key type whose
    /// [min, max] envelope survives an exact-set overflow. Gating a read on a seal that
    /// fails this could only delay the probe side and then scan it unpruned.
    [[nodiscard]] bool canSealPrunePrimaryKey() const;

    void setConditionForQueryConditionCache(UInt64 condition_hash_, const String & condition_);

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    /// The step passes its input through and reads its key, which it finds by name, so the name has to be there once.
    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

private:
    void updateOutputHeader() override;
    void transformPipelineForTransport(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings);

    String filter_column_name;
    DataTypePtr filter_column_type;
    /// Stable structural id (`_runtime_filter_<hash>`), shown in EXPLAIN and serialized, so the build
    /// step and its matching `__applyFilter` carry the same visible id.
    String filter_name;
    /// Random per-plan-build key the built filter is registered under in the `IRuntimeFilterLookup`;
    /// the matching `__applyFilter` looks it up by the same key. `EXPLAIN` does not show it. Only a build
    /// with filter exchanges or built in every join task serializes it, and a cache key never contains it. Any
    /// other deserialized step has an empty key and is inert.
    String filter_key;

    /// See `setBuiltInEveryJoinTask`.
    bool built_in_every_join_task = false;

    RuntimeFilterBuildOptions build_options;

    /// Empty: local build mode (register in this task's lookup). The distributed split sets it afterwards.
    std::optional<TreeExchange> tree_exchange;

    /// Row estimate stamped before the plan is cut; consumed only by the initiator when sizing the
    /// exact phase. Not serialized.
    std::optional<UInt64> estimated_build_rows;
};

}
