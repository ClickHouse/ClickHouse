#include <Processors/QueryPlan/Profiling/Render/FlatJSONPlanRenderer.h>
#include <Processors/QueryPlan/Profiling/Render/PlanJSONKeys.h>

#include <Common/JSONBuilder.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBuffer.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanIndexStats.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <base/types.h>

#include <memory>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <variant>
#include <vector>

namespace DB
{

std::string_view jsonKey(MetricGroupKey key)
{
    switch (key)
    {
        case MetricGroupKey::IO: return "IO";
        case MetricGroupKey::Time: return "Time";
        case MetricGroupKey::Concurrency: return "Concurrency";
        case MetricGroupKey::Left: return "Left";
        case MetricGroupKey::Right: return "Right";
        case MetricGroupKey::HashTable: return "HashTable";
        case MetricGroupKey::Memory: return "Memory";
        case MetricGroupKey::Buffer: return "Buffer";
        case MetricGroupKey::Spill: return "Spill";
        case MetricGroupKey::Build: return "Build";
        case MetricGroupKey::Probe: return "Probe";
        case MetricGroupKey::Cost: return "Cost";
        case MetricGroupKey::Selectivity: return "Selectivity";
        case MetricGroupKey::Output: return "Output";
        case MetricGroupKey::InputLeft: return "InputLeft";
        case MetricGroupKey::InputRight: return "InputRight";
        case MetricGroupKey::RuntimeFilter: return "RuntimeFilter";
    }
}

std::string_view jsonKey(MetricKey key)
{
    switch (key)
    {
        /// A metric the step reports without a name of its own, being the only one in its group.
        /// The text form prints it bare; JSON has nowhere to put a nameless value.
        case MetricKey::Unnamed: return "Value";

        case MetricKey::InputRows: return "InputRows";
        case MetricKey::OutputRows: return "OutputRows";
        case MetricKey::InputBytes: return "InputBytes";
        case MetricKey::OutputBytes: return "OutputBytes";

        case MetricKey::Time: return "Time";
        case MetricKey::TimeShare: return "TimeShare";

        case MetricKey::Concurrency: return "Concurrency";

        case MetricKey::Rows: return "Rows";
        case MetricKey::RowsEstimated: return "RowsEstimated";
        case MetricKey::Matched: return "Matched";
        case MetricKey::MatchRate: return "MatchRate";
        case MetricKey::Fanout: return "Fanout";

        /// Estimated against actual, as the join-order optimizer's cost model saw it.
        case MetricKey::Estimated: return "Estimated";
        case MetricKey::Actual: return "Actual";
        case MetricKey::EstimatedNDV: return "EstimatedNDV";
        case MetricKey::ActualCartesian: return "ActualCartesian";
        case MetricKey::QError: return "QError";

        case MetricKey::UniqueKeys: return "UniqueKeys";
        case MetricKey::Memory: return "Memory";
        case MetricKey::Bytes: return "Bytes";
        case MetricKey::Buckets: return "Buckets";
        case MetricKey::Rehashes: return "Rehashes";

        case MetricKey::LeftSpilled: return "LeftSpilled";
        case MetricKey::RightSpilled: return "RightSpilled";
        case MetricKey::Spilled: return "Spilled";
        case MetricKey::Compressed: return "Compressed";

        case MetricKey::Size: return "Size";
        case MetricKey::Blocks: return "Blocks";
        case MetricKey::Storage: return "Storage";

        case MetricKey::SortTime: return "SortTime";
        case MetricKey::SortTimeShare: return "SortShare";

        case MetricKey::Min: return "Min";
        case MetricKey::Median: return "Median";
        case MetricKey::Max: return "Max";
        case MetricKey::Sum: return "Sum";

        case MetricKey::FilterType: return "Type";
        case MetricKey::ReplacedFilterType: return "Replaced";
        case MetricKey::Reason: return "Reason";
        case MetricKey::SetBits: return "SetBits";
        case MetricKey::RowsChecked: return "RowsChecked";
        case MetricKey::RowsPassed: return "RowsPassed";
        case MetricKey::PassRate: return "PassRate";
        case MetricKey::RowsSkipped: return "RowsSkipped";
        case MetricKey::RowsBeforeReady: return "RowsBeforeReady";
    }
}

namespace
{

/// A metric the step did not collect is written as null rather than as zero, which would read as a
/// measurement that was taken and came out empty. The text form prints `not collected` for it.
JSONBuilder::ItemPtr metricValueToJSON(const MetricValue & value)
{
    return std::visit([](const auto & concrete) -> JSONBuilder::ItemPtr
    {
        using T = std::decay_t<decltype(concrete)>;

        if constexpr (std::is_same_v<T, std::monostate>)
            return std::make_unique<JSONBuilder::JSONNull>();
        else if constexpr (std::is_same_v<T, std::string>)
            return std::make_unique<JSONBuilder::JSONString>(concrete);
        else if constexpr (std::is_same_v<T, Fraction>)
        {
            auto fraction = std::make_unique<JSONBuilder::JSONMap>();
            fraction->add(PlanJSONKeys::numerator, concrete.numerator);
            fraction->add(PlanJSONKeys::denominator, concrete.denominator);
            return fraction;
        }
        else
            return std::make_unique<JSONBuilder::JSONNumber<T>>(concrete);
    }, value);
}

std::unique_ptr<JSONBuilder::JSONMap> metricsToJSON(const MetricList & metrics)
{
    auto map = std::make_unique<JSONBuilder::JSONMap>();

    for (const auto & metric : metrics)
        map->add(String(jsonKey(metric.key)), metricValueToJSON(metric.value));

    return map;
}

/// The Time and Concurrency groups hold one value for the step and then one for its branch, under
/// repeating metric keys; a JSON object cannot repeat a key, so they are written with their own layout.
/// All values are empty when the work intervals were not collected; such a group is left out.
std::unique_ptr<JSONBuilder::JSONMap> stepAndBranchGroupToJSON(const MetricGroup & group)
{
    if (!hasCollectedMetrics(group))
        return nullptr;

    auto map = std::make_unique<JSONBuilder::JSONMap>();
    if (group.key == MetricGroupKey::Time)
    {
        chassert(group.metrics.size() == 4, "unexpected layout of the Time group");
        map->add(PlanJSONKeys::step_time_ns, metricValueToJSON(group.metrics[0].value));
        map->add(PlanJSONKeys::step_time_share, metricValueToJSON(group.metrics[1].value));
        map->add(PlanJSONKeys::branch_time_ns, metricValueToJSON(group.metrics[2].value));
        map->add(PlanJSONKeys::branch_time_share, metricValueToJSON(group.metrics[3].value));
    }
    else
    {
        chassert(group.metrics.size() == 2, "unexpected layout of the Concurrency group");
        map->add(PlanJSONKeys::step, metricValueToJSON(group.metrics[0].value));
        map->add(PlanJSONKeys::branch, metricValueToJSON(group.metrics[1].value));
    }
    return map;
}

/// The `Statistics` of one step. Raw values throughout: the column is meant to be aggregated by
/// a query, which formatted ones would prevent.
std::unique_ptr<JSONBuilder::JSONMap> stepStatisticsToJSON(const AnalyzedStepData & step_data)
{
    auto map = std::make_unique<JSONBuilder::JSONMap>();

    /// Which groups a step reports depends on what it is: every step reports I/O, only a join
    /// reports its sides, only a hash join its table. Absent groups are left out rather than
    /// written empty.
    for (const auto & group : step_data.step_metric_groups)
    {
        if (group.key == MetricGroupKey::Time || group.key == MetricGroupKey::Concurrency)
        {
            if (auto group_map = stepAndBranchGroupToJSON(group))
                map->add(String(jsonKey(group.key)), std::move(group_map));
            continue;
        }
        map->add(String(jsonKey(group.key)), metricsToJSON(group.metrics));
    }

    /// Always present, so that a query over the column can index into it without checking. A step
    /// whose processors never ran reports no stages.
    auto stages = std::make_unique<JSONBuilder::JSONArray>();

    for (const auto & stage : step_data.stage_reports)
    {
        auto stage_map = std::make_unique<JSONBuilder::JSONMap>();

        /// Empty for a step with a single unnamed stage, which is most of them. `label_stages` is
        /// not carried over: it only tells the text form whether to print a `Stage (name):` prefix.
        stage_map->add(PlanJSONKeys::name, stage.name);
        stage_map->add(PlanJSONKeys::group_id, stage.group_id);
        stage_map->add(PlanJSONKeys::wall_clock_time_ns, stage.wall_clock_time_ns);
        stage_map->add(PlanJSONKeys::processors, stage.total_num_processors);

        if (!stage.inline_metrics.empty())
            stage_map->add(PlanJSONKeys::metrics, metricsToJSON(stage.inline_metrics));

        /// The distribution of elapsed time over the processors of this stage: min, median, max, sum.
        if (!stage.processor_distribution.empty())
            stage_map->add(PlanJSONKeys::processor_time_ns, metricsToJSON(stage.processor_distribution));

        stages->add(std::move(stage_map));
    }

    map->add(PlanJSONKeys::stages, std::move(stages));

    return map;
}

/// One node of the flat `Nodes` array.
JSONBuilder::ItemPtr capturedStepToJSON(const CapturedStep & step)
{
    auto map = std::make_unique<JSONBuilder::JSONMap>();

    map->add(PlanJSONKeys::node_type, step.type);
    map->add(PlanJSONKeys::node_id, step.id);

    if (!step.description.empty())
        map->add(PlanJSONKeys::description, step.description);

    auto details = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & line : step.details)
        details->add(line);
    map->add(PlanJSONKeys::details, std::move(details));

    if (step.statistics)
        map->add(PlanJSONKeys::statistics, stepStatisticsToJSON(*step.statistics));

    if (auto indexes = indexStatsToJSON(step.indexes, /*with_addresses=*/ false))
        map->add(PlanJSONKeys::indexes, std::move(indexes));
    if (auto projections = projectionStatsToJSON(step.projections))
        map->add(PlanJSONKeys::projections, std::move(projections));

    auto children = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & child : step.children)
        children->add(child);
    map->add(PlanJSONKeys::children, std::move(children));

    return map;
}

JSONBuilder::ItemPtr capturedPlanToJSON(const CapturedPlan & captured)
{
    auto nodes_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & node : captured.nodes)
        nodes_array->add(capturedStepToJSON(node));

    auto result = std::make_unique<JSONBuilder::JSONMap>();
    result->add(PlanJSONKeys::version, QUERY_PLAN_JSON_VERSION);
    result->add(PlanJSONKeys::root, captured.root_id);

    if (captured.execution_time_ns)
        result->add(PlanJSONKeys::execution_time_ns, *captured.execution_time_ns);
    if (captured.max_threads)
        result->add(PlanJSONKeys::max_threads, *captured.max_threads);
    if (const auto & breakdown = captured.execution_time_breakdown)
    {
        auto breakdown_map = std::make_unique<JSONBuilder::JSONMap>();
        breakdown_map->add(PlanJSONKeys::in_steps_ns, breakdown->in_steps_ns);
        breakdown_map->add(PlanJSONKeys::outside_steps_ns, breakdown->outside_steps_ns);
        breakdown_map->add(PlanJSONKeys::idle_ns, breakdown->idle_ns);
        result->add(PlanJSONKeys::execution_time_breakdown, std::move(breakdown_map));
    }

    auto collected = std::make_unique<JSONBuilder::JSONMap>();
    collected->add(PlanJSONKeys::collected_time, captured.collected.work_intervals);
    collected->add(PlanJSONKeys::collected_join_matches, captured.collected.join_matches);
    result->add(PlanJSONKeys::collected, std::move(collected));

    if (captured.failure)
    {
        auto failure = std::make_unique<JSONBuilder::JSONMap>();
        if (captured.failure->node_id)
        {
            failure->add("NodeId", *captured.failure->node_id);
            failure->add("GroupId", captured.failure->group_id);
        }
        failure->add("Processor", captured.failure->processor_name);
        result->add("Failure", std::move(failure));
    }

    auto output_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : captured.output)
        output_array->add(column);
    result->add(PlanJSONKeys::output, std::move(output_array));

    result->add(PlanJSONKeys::nodes, std::move(nodes_array));

    return result;
}

}

namespace
{

JSONBuilder::FormatSettings jsonFormatSettings(FormatSettings & format_settings)
{
    /// The consumer of this column is a program, and a 64-bit integer quoted as a string is one
    /// more thing for it to undo before it can aggregate.
    format_settings.json.quote_64bit_integers = false;
    return JSONBuilder::FormatSettings{.settings = format_settings};
}

}

void FlatJSONPlanRenderer::renderError(const String & message, WriteBuffer & out)
{
    JSONBuilder::JSONMap error_map;
    error_map.add(PlanJSONKeys::error, message);

    FormatSettings format_settings;
    auto json_format_settings = jsonFormatSettings(format_settings);
    JSONBuilder::FormatContext format_context{.out = out};
    error_map.format(json_format_settings, format_context);
}

void FlatJSONPlanRenderer::render(const CapturedPlan & captured, WriteBuffer & out)
{
    FormatSettings format_settings;
    auto json_format_settings = jsonFormatSettings(format_settings);
    JSONBuilder::FormatContext format_context{.out = out};
    capturedPlanToJSON(captured)->format(json_format_settings, format_context);
}

}
