#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Formats/FormatSettings.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/DistinctTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/TotalsHavingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/ExpressionActions.h>
#include <IO/Operators.h>
#include <Common/JSONBuilder.h>
#include <Core/SettingsEnums.h>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsFloat totals_auto_threshold;
    extern const QueryPlanSerializationSettingsTotalsMode totals_mode;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

static ITransformingStep::Traits getTraits(bool has_filter)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = true,
            .preserves_number_of_streams = false,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = !has_filter,
        }
    };
}

TotalsHavingStep::TotalsHavingStep(
    SharedHeader input_header_,
    const AggregateDescriptions & aggregates_,
    bool overflow_row_,
    std::optional<ActionsDAG> actions_dag_,
    const std::string & filter_column_,
    bool remove_filter_,
    TotalsMode totals_mode_,
    float auto_include_threshold_,
    bool final_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(TotalsHavingTransform::transformHeader(
            *input_header_,
            actions_dag_ ? &*actions_dag_ : nullptr,
            filter_column_,
            remove_filter_,
            final_,
            getAggregatesMask(*input_header_, aggregates_))),
        getTraits(!filter_column_.empty()))
    , aggregates(aggregates_)
    , overflow_row(overflow_row_)
    , actions_dag(std::move(actions_dag_))
    , filter_column_name(filter_column_)
    , remove_filter(remove_filter_)
    , totals_mode(totals_mode_)
    , auto_include_threshold(auto_include_threshold_)
    , final(final_)
{
}

void TotalsHavingStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto actions_settings = settings.getActionsSettings();
    /// ArrayJoin is not supported in Having and we have to disable lazy columns
    /// replication to avoid block structure mismatch during query analisys.
    actions_settings.enable_lazy_columns_replication = false;
    auto expression_actions = actions_dag ? std::make_shared<ExpressionActions>(std::move(*actions_dag), actions_settings) : nullptr;

    auto totals_having = std::make_shared<TotalsHavingTransform>(
        pipeline.getHeader(),
        getAggregatesMask(pipeline.getHeader(), aggregates),
        overflow_row,
        expression_actions,
        filter_column_name,
        remove_filter,
        totals_mode,
        auto_include_threshold,
        final);

    pipeline.addTotalsHavingTransform(std::move(totals_having));

    if (expression_actions && !blocksHaveEqualStructure(pipeline.getHeader(), *output_header))
    {
        auto columns_contain_compiled_function = getColumnsContainCompiledFunction(expression_actions->getActionsDAG());
        auto convert_actions_dag = ActionsDAG::makeConvertingActions(
            pipeline.getHeader().getColumnsWithTypeAndName(),
            output_header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            nullptr, false, false, nullptr,
            &columns_contain_compiled_function);
        auto convert_actions = std::make_shared<ExpressionActions>(std::move(convert_actions_dag), settings.getActionsSettings());

        auto converted_header = std::make_shared<const Block>(ExpressionTransform::transformHeader(pipeline.getHeader(), convert_actions->getActionsDAG()));
        pipeline.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<ExpressionTransform>(header, converted_header, convert_actions);
        });
    }

    /// Pipeline is resized to single stream before TotalsHavingTransform. So, we need to resize it back to "default" number of streams after transform.
    pipeline.resize(settings.max_threads);
}

static String totalsModeToString(TotalsMode totals_mode, double auto_include_threshold)
{
    switch (totals_mode)
    {
        case TotalsMode::BEFORE_HAVING:
            return "before_having";
        case TotalsMode::AFTER_HAVING_INCLUSIVE:
            return "after_having_inclusive";
        case TotalsMode::AFTER_HAVING_EXCLUSIVE:
            return "after_having_exclusive";
        case TotalsMode::AFTER_HAVING_AUTO:
            return "after_having_auto threshold " + std::to_string(auto_include_threshold);
    }
}

void TotalsHavingStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    settings.out << prefix << "Filter column: ";

    settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(filter_column_name, settings.pretty_names) : filter_column_name);

    if (!settings.pretty && remove_filter)
        settings.out << " (removed)";

    settings.out << '\n';
    settings.out << prefix << "Mode: " << totalsModeToString(totals_mode, static_cast<double>(auto_include_threshold)) << '\n';

    if (!settings.compact && actions_dag)
    {
        bool first = true;
        auto expression = std::make_shared<ExpressionActions>(actions_dag->clone());
        for (const auto & action : expression->getActions())
        {
            settings.out << prefix << (first ? "Actions: "
                                            : "         ");
            first = false;
            settings.out << action.toString() << '\n';
        }
    }
}

void TotalsHavingStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Mode", totalsModeToString(totals_mode, static_cast<double>(auto_include_threshold)));
    if (actions_dag)
    {
        map.add("Filter column", filter_column_name);
        if (actions_dag)
        {
            auto expression = std::make_shared<ExpressionActions>(actions_dag->clone());
            map.add("Expression", expression->toTree());
        }
    }
}

void TotalsHavingStep::updateOutputHeader()
{
    output_header =
        std::make_shared<const Block>(TotalsHavingTransform::transformHeader(
            *input_headers.front(),
            getActions(),
            filter_column_name,
            remove_filter,
            final,
            getAggregatesMask(*input_headers.front(), aggregates)));
}

void TotalsHavingStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 /*version*/) const
{
    settings[QueryPlanSerializationSetting::totals_mode] = totals_mode;
    settings[QueryPlanSerializationSetting::totals_auto_threshold] = auto_include_threshold;
}

void TotalsHavingStep::serialize(Serialization & ctx) const
{
    UInt8 flags = 0;
    if (final)
        flags |= 1;
    if (overflow_row)
        flags |= 2;
    if (actions_dag)
        flags |= 4;
    if (actions_dag && remove_filter)
        flags |= 8;

    writeIntBinary(flags, ctx.out);

    serializeAggregateDescriptions(aggregates, ctx.out, ctx.data_type_encoding_version, ctx.for_cache_key, ctx.input_header);

    if (actions_dag)
    {
        ctx.writeColumnName(filter_column_name);
        actions_dag->serialize(ctx.out, ctx.actions_dag_version, ctx.registry, ctx.input_header);
    }
}

QueryPlanStepPtr TotalsHavingStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "TotalsHaving must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    bool final = bool(flags & 1);
    bool overflow_row = bool(flags & 2);
    bool has_actions_dag = bool(flags & 4);
    bool remove_filter_column = bool(flags & 8);

    AggregateDescriptions aggregates;
    deserializeAggregateDescriptions(aggregates, ctx.in, ctx.max_type_complexity);
    checkDeserializedFinalizedAggregates(aggregates, *ctx.input_headers.front());

    std::optional<ActionsDAG> actions_dag;
    String filter_column_name;
    if (has_actions_dag)
    {
        readStringBinary(filter_column_name, ctx.in);

        actions_dag = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);
    }

    return std::make_unique<TotalsHavingStep>(
        ctx.input_headers.front(),
        std::move(aggregates),
        overflow_row,
        std::move(actions_dag),
        std::move(filter_column_name),
        remove_filter_column,
        ctx.settings[QueryPlanSerializationSetting::totals_mode],
        ctx.settings[QueryPlanSerializationSetting::totals_auto_threshold],
        final);
}

QueryPlanStepPtr TotalsHavingStep::clone() const
{
    return std::make_unique<TotalsHavingStep>(*this);
}

void registerTotalsHavingStep(QueryPlanStepRegistry & registry);
void registerTotalsHavingStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("TotalsHaving", TotalsHavingStep::deserialize);
}

}
