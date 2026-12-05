#include <iterator>
#include <ranges>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <variant>
#include <Processors/Port.h>
#include <Processors/ISpillable.h>
#include <Processors/QueryPlan/Profiling/Analysis/AnalyzePlanStats.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/Profiling/Analysis/JoinBranchCosts.h>
#include <Processors/QueryPlan/Profiling/Analysis/JoinStatsAnalyzer.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Processors/QueryPlan/Profiling/Analysis/StepStatsAnalyzer.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Processors/QueryPlan/Profiling/Execution/StepWallClock.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

/// Printed in place of a parallelism or concurrency value when there was no work to measure it on.
constexpr std::string_view unknown_value_text = "Unknown";

String formatStepMetricValue(const StepMetric & metric)
{
    if (std::holds_alternative<std::monostate>(metric.value))
        return String(missingValueText(metric.key));

    if (const auto * fraction = std::get_if<Fraction>(&metric.value))
        return fmt::format("{:.2f}/{:.0f}", fraction->numerator, fraction->denominator);

    const MetricFormat format = formatOf(metric.key);

    if (format == MetricFormat::Raw)
        return std::visit([](const auto & value) -> String
        {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, std::string>)
                return value;
            else if constexpr (std::is_arithmetic_v<T>)
                return fmt::format("{}", value);
            else
                return {};
        }, metric.value);

    const double numeric = std::visit([](const auto & value) -> double
    {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_arithmetic_v<T>)
            return static_cast<double>(value);
        else
            return 0.0;
    }, metric.value);

    switch (format)
    {
        case MetricFormat::Bytes:
            return formatReadableSizeWithDecimalSuffix(numeric);
        case MetricFormat::Quantity:
            return formatReadableQuantity(numeric);
        case MetricFormat::Time:
            return formatReadableTime(numeric);
        case MetricFormat::Percent:
            return fmt::format("{:.2f}%", numeric);
        case MetricFormat::Ratio:
            return fmt::format("{:.2f}", numeric);
        case MetricFormat::Selectivity:
            return fmt::format("{:.4g}", numeric);
        case MetricFormat::Fraction:
        case MetricFormat::Raw:
            return {};
    }
    return {};
}

void printMetricGroup(const MetricGroup & metric_group, WriteBuffer & out, const std::string & prefix)
{
    if (metric_group.metrics.empty())
        return;

    out << prefix << toString(metric_group.key) << ": ";

    bool first = true;
    for (const auto & metric : metric_group.metrics)
    {
        if (!first)
            out << " · ";
        first = false;
        const std::string_view name = toString(metric.key);
        if (name.empty())
            out << formatStepMetricValue(metric);
        else
            out << name << " " << formatStepMetricValue(metric);
    }
    out << "\n";
}

/// The group is built by `runtimeFilterAnalysisReport`: the type first, then the reason right after it if the filter
/// is disabled, then the optional details. Printed as, e.g., `Runtime filter (exact set, 1000 unique keys, size 32.77 KB)`
/// or `Runtime filter (disabled: bloom filter saturated, size 524.29 KB, set bits 0.07%)`.
void printRuntimeFilterGroup(const MetricGroup & filter_group, WriteBuffer & out, const std::string & prefix)
{
    if (filter_group.metrics.empty())
        return;

    chassert(filter_group.metrics.front().key == MetricKey::FilterType, "unexpected layout of the Runtime filter group");

    out << prefix << toString(filter_group.key) << " (" << formatStepMetricValue(filter_group.metrics.front());
    for (const auto & metric : filter_group.metrics | std::views::drop(1))
    {
        switch (metric.key)
        {
            case MetricKey::Reason: out << ": " << formatStepMetricValue(metric); break;
            case MetricKey::ReplacedFilterType: out << ", replaced " << formatStepMetricValue(metric); break;
            case MetricKey::UniqueKeys:
                /// Not rounded, to compare it with `join_runtime_filter_exact_values_limit`.
                if (const auto * keys = std::get_if<UInt64>(&metric.value))
                    out << ", " << *keys << " " << toString(metric.key);
                else
                    out << ", " << toString(metric.key) << " " << formatStepMetricValue(metric);
                break;
            default: out << ", " << toString(metric.key) << " " << formatStepMetricValue(metric); break;
        }
    }
    out << ")\n";
}

/// The group is built by makeIOGroup, so a missing metric means the two went out of sync
UInt64 getQuantity(const MetricGroup & metric_group, MetricKey key)
{
    const auto quantity = findQuantity(metric_group, key);
    chassert(quantity, "metric is missing from the I/O group");
    return quantity.value_or(0);
}

void printIOGroup(const MetricGroup & io_group, WriteBuffer & out, const std::string & prefix)
{
    const UInt64 input_rows = getQuantity(io_group, MetricKey::InputRows);
    const UInt64 output_rows = getQuantity(io_group, MetricKey::OutputRows);
    const UInt64 input_bytes = getQuantity(io_group, MetricKey::InputBytes);
    const UInt64 output_bytes = getQuantity(io_group, MetricKey::OutputBytes);

    const UInt8 precision_rows_in = input_rows < 1000 ? 0 : 2;
    const UInt8 precision_rows_out = output_rows < 1000 ? 0 : 2;

    out << prefix << "I/O: rows "
        << formatReadableQuantity(static_cast<double>(input_rows), precision_rows_in) << " → "
        << formatReadableQuantity(static_cast<double>(output_rows), precision_rows_out);

    if (input_rows != output_rows && input_rows != 0)
        out << fmt::format(" ({:.2f}%)", 100.0 * static_cast<double>(output_rows) / static_cast<double>(input_rows));

    if (input_bytes != 0 || output_bytes != 0)
    {
        const UInt8 precision_bytes_in = input_bytes < 1000 ? 0 : 2;
        const UInt8 precision_bytes_out = output_bytes < 1000 ? 0 : 2;
        out << " · " << formatReadableSizeWithDecimalSuffix(static_cast<double>(input_bytes), precision_bytes_in)
            << " → " << formatReadableSizeWithDecimalSuffix(static_cast<double>(output_bytes), precision_bytes_out);
    }
    out << "\n";
}

/// The group is built by `makeTimingReport`: a (time, share) pair for the step, then one for its branch.
void printTimeGroup(const MetricGroup & time_group, WriteBuffer & out, const std::string & prefix)
{
    if (!hasCollectedMetrics(time_group))
        return;

    chassert(time_group.metrics.size() == 4, "unexpected layout of the Time group");

    auto print_part = [&](std::string_view name, const StepMetric & time, const StepMetric & share)
    {
        out << name << " " << formatStepMetricValue(time);
        if (!std::holds_alternative<std::monostate>(share.value))
            out << " (" << formatStepMetricValue(share) << ")";
    };

    out << prefix << toString(time_group.key) << ": ";
    print_part("step", time_group.metrics[0], time_group.metrics[1]);
    out << " · ";
    print_part("branch", time_group.metrics[2], time_group.metrics[3]);
    out << "\n";
}

/// The group is built by `makeConcurrencyReport`: the step value, then the branch value.
void printConcurrencyGroup(const MetricGroup & concurrency_group, WriteBuffer & out, const std::string & prefix)
{
    /// Empty when work intervals were not collected, see `makeConcurrencyReport`.
    if (concurrency_group.metrics.empty())
        return;

    chassert(concurrency_group.metrics.size() == 2, "unexpected layout of the Concurrency group");

    /// An empty value means the step (or its subtree) did no work, so there is no concurrency to report.
    const auto format_part = [](const StepMetric & metric) -> String
    {
        if (std::holds_alternative<std::monostate>(metric.value))
            return String(unknown_value_text);
        return formatStepMetricValue(metric);
    };

    out << prefix << toString(concurrency_group.key) << ": "
        << "step " << format_part(concurrency_group.metrics[0]) << " · "
        << "branch " << format_part(concurrency_group.metrics[1]) << "\n";
}

void printStage(const AnalyzedStage & stage, bool label_stages, WriteBuffer & out, const std::string & prefix, bool processors_info)
{
    out << prefix << "  ";
    if (label_stages)
    {
        out << "Stage";
        if (!stage.name.empty())
            out << " (" << stage.name << ")";
        out << ": ";
    }
    out << "time " << formatReadableTime(static_cast<double>(stage.wall_clock_time_ns))
        << " (" << formatStepMetricValue({MetricKey::TimeShare, stage.share_of_query_time}) << ")" << " · parallelism "
        << (stage.wall_clock_time_ns ? fmt::format("{:.2f}/{}", stage.parallelism, stage.max_parallelism) : String(unknown_value_text));

    for (const auto & metric : stage.inline_metrics)
        out << " · " << toString(metric.key) << " " << formatStepMetricValue(metric);

    out << "\n";

    if (processors_info)
    {
        out << prefix << "    Time per processor (" << stage.total_num_processors << "): ";
        bool first = true;
        for (const auto & metric : stage.processor_distribution)
        {
            if (!first)
                out << " · ";
            first = false;
            out << toString(metric.key) << " " << formatStepMetricValue(metric);
        }
        out << "\n";
    }
}

}

AnalyzeStepsStats::AnalyzeStepsStats(
    const QueryPipeline & pipeline,
    StepProfiler & step_profiler,
    UInt64 execution_start_ns,
    UInt64 execution_query_time_ns_)
: plan_snapshot(step_profiler.getPlanSnapshot())
, max_num_threads_per_query(pipeline.getNumThreads())
, execution_query_time_ns(execution_query_time_ns_)
{
    const auto & processors = pipeline.getProcessors();

    collectIOStats(processors);
    collectSpillStats(processors);
    const auto elapsed_per_step_group = collectTimingStats(step_profiler, processors, pipeline.getRemovedProcessorProfiles());
    computeDistribution(elapsed_per_step_group);
    computeJoinBranchCosts();

    /// Work intervals are collected only when asked for: the `time` setting of `EXPLAIN ANALYZE`, or
    /// `log_query_plans_time` for a logged plan.
    if (const auto work_intervals = step_profiler.extractWorkIntervals(execution_start_ns); !work_intervals.empty())
    {
        /// The analysis takes memory in proportion to the intervals, a few times as much as they do. Running
        /// out of it drops the intervals, as running out of memory to record them does, and not the statistics.
        try
        {
            interval_timings.emplace(work_intervals, plan_snapshot);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                throw;

            step_profiler.dropWorkIntervals();
        }
    }
}

std::optional<ExecutionTimeBreakdown> AnalyzeStepsStats::executionTimeBreakdown() const
{
    if (!interval_timings)
        return std::nullopt;
    return interval_timings->executionTimeBreakdown(execution_query_time_ns);
}

void AnalyzeStepsStats::collectIOStats(const Processors & processors)
{
    auto crosses_step_boundary = [](const IProcessor & owner, const IProcessor & neighbour)
    {
        return owner.getQueryPlanStepIndex() != neighbour.getQueryPlanStepIndex();
    };

    for (const auto & proc : processors)
    {
        const UInt64 step_id = proc->getQueryPlanStepIndex();

        if (step_id == PlanStepIndex::NONE)
            continue;

        auto & step_stats = stats_by_step[step_id];

        processors_by_step[step_id].push_back(proc.get());

        for (const auto & input_port : proc->getInputs())
        {
            if (!input_port.isConnected())
                continue;

            if (crosses_step_boundary(*proc, input_port.getOutputPort().getProcessor()))
            {
                const auto counters = proc->getPortDataCounters(input_port);
                step_stats.input_rows += counters.rows;
                step_stats.input_bytes += counters.bytes;
            }
        }

        for (const auto & output_port : proc->getOutputs())
        {
            if (!output_port.isConnected())
                continue;

            if (crosses_step_boundary(*proc, output_port.getInputPort().getProcessor()))
            {
                const auto counters = proc->getPortDataCounters(output_port);
                step_stats.output_rows += counters.rows;
                step_stats.output_bytes += counters.bytes;
            }
        }
    }
}

void AnalyzeStepsStats::collectSpillStats(const Processors & processors)
{
    /// Whether the step a processor belongs to is the builder of a set, answered from the
    /// snapshot because the processors outlive the plan.
    const auto creates_a_set = [this](UInt64 step_id)
    {
        const auto * analyzer = plan_snapshot.find(step_id);
        return analyzer && analyzer->isCreatingSet();
    };

    UnorderedMapWithMemoryTracking<const TemporaryDataOnDiskScope *, UInt64> steps_by_scope;
    for (const auto & processor : processors)
    {
        const UInt64 step_id = processor->getQueryPlanStepIndex();
        if (step_id == PlanStepIndex::NONE)
            continue;

        for (const auto * spillable : processor->getSpillables())
        {
            const auto * scope = spillable->getSpillScope();
            if (!scope)
                continue;

            /// A set's builder and consumers share its scope. Attribute its lifetime total to
            /// `CreatingSet` when present; sets built during index analysis have only consumers here.
            auto [it, inserted] = steps_by_scope.try_emplace(scope, step_id);
            if (!inserted && creates_a_set(step_id))
                it->second = step_id;
        }
    }

    for (const auto & [scope, step_id] : steps_by_scope)
        spilled_bytes_by_step[step_id] += scope->getSpilledBytes();
}

AnalyzeStepsStats::ElapsedTimesPerStepGroup AnalyzeStepsStats::collectTimingStats(
    const StepProfiler & step_profiler, const Processors & processors, const RemovedProcessorProfiles & removed_profiles)
{
    ElapsedTimesPerStepGroup elapsed_per_step_group;

    auto add_processor = [&](UInt64 step_id, size_t group, UInt64 elapsed_ns)
    {
        if (step_id == PlanStepIndex::NONE || elapsed_ns == 0)
            return;

        const auto step_group_key = std::make_pair(step_id, group);
        auto & group_stats = stats_by_step_group[step_group_key];
        group_stats.sum_elapsed_ns += elapsed_ns;
        ++group_stats.total_num_processors;
        elapsed_per_step_group[step_group_key].insert(elapsed_ns);

        if (group_stats.wall_clock_time_ns == 0)
            if (const auto * clock = step_profiler.findClockForStep(step_id, group))
                group_stats.wall_clock_time_ns = clock->getStepWallTime();
    };

    for (const auto & proc : processors)
        add_processor(proc->getQueryPlanStepIndex(), proc->getQueryPlanStepGroup(), proc->getElapsedNs());

    for (const auto & profile : removed_profiles)
        add_processor(profile.plan_step_index, profile.plan_group, profile.elapsed_ns);

    return elapsed_per_step_group;
}

void AnalyzeStepsStats::computeDistribution(const ElapsedTimesPerStepGroup & elapsed_per_step_group)
{
    /// Compute the per-processor elapsed time distribution for each (step, group).
    /// The multiset is already sorted, so min/max are its bounds and the median is the middle element.
    for (const auto & [step_group_key, elapsed] : elapsed_per_step_group)
    {
        if (elapsed.empty())
            continue;

        auto & group_stats = stats_by_step_group[step_group_key];
        group_stats.min_elapsed_ns = *elapsed.begin();
        group_stats.max_elapsed_ns = *elapsed.rbegin();

        const size_t count = elapsed.size();
        const auto middle = std::next(elapsed.begin(), count / 2);
        group_stats.median_elapsed_ns = (count % 2 == 1)
            ? *middle
            : (*std::prev(middle) + *middle) / 2;
    }
}

void AnalyzeStepsStats::computeJoinBranchCosts()
{
    CardinalityByJoinStep cardinality_by_join_step;

    for (const auto & [step_id, analyzer] : plan_snapshot.analyzers)
    {
        if (!analyzer.isJoin())
            continue;

        const auto processors_it = processors_by_step.find(step_id);
        if (processors_it == processors_by_step.end())
            continue;

        StepAnalysisReport report;
        if (analyzer.reporter)
            report = analyzer.reporter(processors_it->second);

        UInt64 output_rows = 0;
        if (const auto io_it = stats_by_step.find(step_id); io_it != stats_by_step.end())
            output_rows = io_it->second.output_rows;

        cardinality_by_join_step[step_id] = analyzer.join_cardinality(report, output_rows);

        join_raw_reports.emplace(step_id, std::move(report));
    }

    const JoinBranchCosts join_branch_costs(plan_snapshot, cardinality_by_join_step);
    for (auto & [step_id, report] : join_raw_reports)
    {
        MetricGroup cost_group{MetricGroupKey::Cost, {}};
        cost_group.metrics.emplace_back(MetricKey::Actual, optionalQuantity(join_branch_costs.getBranchCost(step_id)));
        report.push_back(std::move(cost_group));
    }
}

StepStatsContext AnalyzeStepsStats::makeContext(UInt64 step_id, const StepAnalyzer & analyzer) const
{
    StepStatsContext context;
    context.execution_query_time_ns = execution_query_time_ns;
    context.max_num_threads_per_query = max_num_threads_per_query;
    context.groups = analyzer.groups;

    if (const auto step_stats_it = stats_by_step.find(step_id); step_stats_it != stats_by_step.end())
        context.io = step_stats_it->second;

    for (const auto & group : context.groups)
        if (const auto group_stats_it = stats_by_step_group.find(std::make_pair(step_id, group.id)); group_stats_it != stats_by_step_group.end())
            context.group_stats[group.id] = group_stats_it->second;

    if (interval_timings)
        context.time_and_conc_stats = interval_timings->findTiming(step_id);

    return context;
}

AnalyzedStepData AnalyzeStepsStats::analyzeStep(const IQueryPlanStep * step) const
{
    return analyzeStep(step->getStepIndex());
}

AnalyzedStepData AnalyzeStepsStats::analyzeStep(UInt64 step_id) const
{
    /// Every step analysed here comes from the walk that filled the snapshot, so it has an entry.
    /// One without would be shaped as a plain single-stage step and report none of its metrics.
    const auto analyzer_it = plan_snapshot.analyzers.find(step_id);
    chassert(analyzer_it != plan_snapshot.analyzers.end(), "a step is being analysed that the plan snapshot does not know");
    static const StepAnalyzer unknown_step;
    const StepAnalyzer & analyzer = analyzer_it != plan_snapshot.analyzers.end() ? analyzer_it->second : unknown_step;

    StepAnalysisReport raw_report;
    if (const auto report_it = join_raw_reports.find(step_id); report_it != join_raw_reports.end())
    {
        /// A join's report was already read, to accumulate the branch costs.
        raw_report = report_it->second;
    }
    else if (analyzer.reporter)
    {
        StepProcessors step_processors;
        if (const auto processors_it = processors_by_step.find(step_id); processors_it != processors_by_step.end())
            step_processors = processors_it->second;

        raw_report = analyzer.reporter(step_processors);
    }

    if (const auto it = spilled_bytes_by_step.find(step_id); it != spilled_bytes_by_step.end() && it->second)
    {
        auto * spill_group = findGroup(raw_report, MetricGroupKey::Spill);
        if (!spill_group)
            spill_group = &raw_report.emplace_back(MetricGroupKey::Spill, MetricList{});
        spill_group->metrics.emplace_back(MetricKey::Spilled, it->second);
    }

    auto context_for_step = makeContext(step_id, analyzer);
    if (analyzer.finish)
        return analyzer.finish(context_for_step, std::move(raw_report));

    return analyzeDefaultStep(context_for_step, std::move(raw_report));
}

void AnalyzeStepsStats::renderStep(const AnalyzedStepData & step_data, WriteBuffer & out, const std::string & prefix, bool processors_info) const
{
    for (const auto & group : step_data.step_metric_groups)
    {
        if (group.key == MetricGroupKey::IO)
        {
            printIOGroup(group, out, prefix);
            continue;
        }

        if (group.key == MetricGroupKey::Time)
        {
            printTimeGroup(group, out, prefix);
            continue;
        }

        if (group.key == MetricGroupKey::Concurrency)
        {
            printConcurrencyGroup(group, out, prefix);
            continue;
        }

        if (group.key == MetricGroupKey::RuntimeFilter)
        {
            printRuntimeFilterGroup(group, out, prefix);
            continue;
        }

        printMetricGroup(group, out, prefix);
    }

    for (const auto & stage : step_data.stage_reports)
        printStage(stage, step_data.label_stages, out, prefix, processors_info);
}

void AnalyzeStepsStats::printStepStats(const IQueryPlanStep * step, WriteBuffer & out, const std::string & prefix, bool processors_info) const
{
    if (!step)
        return;

    renderStep(analyzeStep(step), out, prefix, processors_info);
}

};
