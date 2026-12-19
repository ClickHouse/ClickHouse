#include <Interpreters/InterpreterSelectQueryFromPlan.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Profiling/Capture/QueryPlanLogCapture.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_concurrency_control;
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

InterpreterSelectQueryFromPlan::InterpreterSelectQueryFromPlan(
    QueryPlan && query_plan_,
    const ContextPtr & context_,
    const SelectQueryOptions & select_query_options_,
    ResultColumnOrigins result_column_origins_)
    : query_plan(std::move(query_plan_))
    , context(Context::createCopy(context_))
    , select_query_options(select_query_options_)
    , result_column_origins(std::move(result_column_origins_))
{
}

BlockIO InterpreterSelectQueryFromPlan::execute()
{
    QueryPlanOptimizationSettings optimization_settings(context);
    BuildQueryPipelineSettings build_pipeline_settings(context);

    query_plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);

    /// Cutting the descriptions to length makes every step resize its own, so it is done only when
    /// something is going to read them, like in `InterpreterSelectQueryAnalyzer::buildQueryPipeline`.
    if (plan_log_capture)
        optimization_settings.max_step_description_length = context->getSettingsRef()[Setting::query_plan_max_step_description_length];

    auto pipeline_builder = std::move(*query_plan.buildQueryPipeline(
        optimization_settings, build_pipeline_settings, /*do_optimize=*/true, plan_log_capture.get()));

    BlockIO result;
    result.pipeline = QueryPipelineBuilder::getPipeline(std::move(pipeline_builder));

    if (!select_query_options.ignore_quota && select_query_options.to_stage == QueryProcessingStage::Complete)
        result.pipeline.setQuota(context->getQuota());

    return result;
}

}
