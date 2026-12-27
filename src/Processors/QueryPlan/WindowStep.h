#pragma once
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/SortingStep.h>

#include <Interpreters/WindowDescription.h>

#include <WindowFunctions/Common/WindowFunctionSettings.h>

namespace DB
{

class WindowTransform;

class WindowStep : public ITransformingStep
{
public:
    explicit WindowStep(const SharedHeader & input_header_,
            const WindowDescription & window_description_,
            const VectorWithMemoryTracking<WindowFunctionDescription> & window_functions_,
            bool streams_fan_out_,
            const SortingStep::Settings & sort_settings_,
            const WindowFunctionSettings & function_settings_);

    [[nodiscard]] String getName() const override { return "Window"; }

    [[nodiscard]] bool hasCorrelatedExpressions() const override
    {
        for (const auto & actions : window_description.partition_by_actions)
            if (actions && actions->hasCorrelatedColumns())
                return true;
        for (const auto & actions : window_description.order_by_actions)
            if (actions && actions->hasCorrelatedColumns())
                return true;
        return false;
    }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    /// Window functions are always computed on the initiator (never on replicas), so a plan with a
    /// window function must still be recognized as "simple enough" for the automatic parallel replicas
    /// optimization (see `considerEnablingParallelReplicas`), otherwise it is rejected outright and no
    /// statistics are collected. Hence we report support here.
    ///
    /// Note that, unlike `SortingStep`/`LimitStep`, `WindowStep` does NOT attach a
    /// `RuntimeDataflowStatisticsCollector` in `transformPipeline`: it can never be the replica-output
    /// boundary (replicas ship the pre-window columns, and the window result columns appended above are
    /// never sent to the initiator), so instrumenting it would count the window result as replica output
    /// and inflate the cost model.
    ///
    /// For a window function over a bare table scan the replica-output boundary would be the reading
    /// step itself, which records only input bytes, so output bytes cannot be estimated there;
    /// `considerEnablingParallelReplicas` skips the optimization for such plans instead of feeding
    /// `output_bytes = 0` (i.e. "shipping all pre-window rows to the initiator is free") into the cost
    /// model. Statistics are collected when a proper boundary exists below the window, e.g. an
    /// aggregation whose result the window function consumes.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] const WindowDescription & getWindowDescription() const;

    [[nodiscard]] const VectorWithMemoryTracking<WindowFunctionDescription> & getWindowFunctions() const { return window_functions; }

    [[nodiscard]] const SortingStep::Settings & getSortSettings() const { return sort_settings; }

    [[nodiscard]] const WindowFunctionSettings & getFunctionSettings() const { return function_settings; }

    /// After the last window the pipeline is resized back to `max_threads` for downstream parallelism.
    [[nodiscard]] bool hasStreamsFanOut() const { return streams_fan_out; }

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool canRemoveUnusedColumns() const override { return true; }
    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    /// The columns that the step reads itself: the keys of the window and the arguments of the functions.
    [[nodiscard]] NameSet getReadColumns() const;

private:
    void updateOutputHeader() override;

    WindowDescription window_description;
    VectorWithMemoryTracking<WindowFunctionDescription> window_functions;
    bool streams_fan_out;
    SortingStep::Settings sort_settings;
    WindowFunctionSettings function_settings;
};

}
