#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/Transforms/CountAffectedRowsTransform.h>
#include <Storages/MutationCommands.h>

#include <functional>

namespace DB
{

/// Executes a window of row-mask `ActionsDAG` steps on one mutation stream, optionally replacing
/// the window with a single united `ActionsDAG` built lazily after `CreatingSets` finishes.
class RowMaskActionsBatchStep final : public ITransformingStep
{
public:
    struct PreparedStage
    {
        ExpressionActions actions;
        Block input_header;
        VectorWithMemoryTracking<ssize_t> input_positions;
    };
    using PreparedActions = VectorWithMemoryTracking<PreparedStage>;
    using MakeUnionCallback = std::function<std::optional<ActionsDAG>(const Block & input_header, const Block & output_header)>;

    struct ActionWithCounter
    {
        ActionsDAG dag;
        String command_index_column_name;
        AffectedRowsCounterPtr counter;
    };

    struct CounterSpec
    {
        size_t after_action_index = 0;
        size_t command_index_column_position = 0;
        AffectedRowsCounterPtr counter;
    };

    RowMaskActionsBatchStep(
        SharedHeader input_header_,
        VectorWithMemoryTracking<ActionWithCounter> actions_,
        const ExpressionActionsSettings & actions_settings_,
        MakeUnionCallback make_union_ = {});

    String getName() const override { return "RowMaskActionsBatch"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

private:
    void updateOutputHeader() override { rebuildPreparedActions(); }
    void rebuildPreparedActions();

    VectorWithMemoryTracking<ActionWithCounter> action_specs;
    std::shared_ptr<const PreparedActions> prepared_actions;
    VectorWithMemoryTracking<CounterSpec> counter_specs;
    size_t input_mask_position = 0, output_mask_position = 0;
    ExpressionActionsSettings actions_settings;
    MakeUnionCallback make_union;
};

}
