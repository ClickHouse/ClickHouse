#include <QueryPipeline/DistributedPlanSpans.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>

namespace DB
{

static Int64 nowMicroseconds()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

DistributedPlanStageProgress::DistributedPlanStageProgress(const DistributedQueryPlan & plan)
{
    for (const auto & [stage_name, stage] : plan.stages)
        stages.emplace(stage_name, std::make_unique<Stage>(stage.tasks.size()));
}

void DistributedPlanStageProgress::taskSucceeded(const String & stage_name) noexcept
{
    const auto it = stages.find(stage_name);
    if (it == stages.end())
        return;

    Stage & stage = *it->second;
    const Int64 now_us = nowMicroseconds();
    Int64 latest_us = stage.latest_finish_us.load();
    while (latest_us < now_us && !stage.latest_finish_us.compare_exchange_weak(latest_us, now_us))
    {
    }
    ++stage.succeeded_tasks;
}

std::optional<std::chrono::system_clock::time_point> DistributedPlanStageProgress::getFinishTime(const String & stage_name) const
{
    const auto it = stages.find(stage_name);
    if (it == stages.end())
        return {};

    const Stage & stage = *it->second;
    if (stage.tasks == 0 || stage.succeeded_tasks.load() != stage.tasks)
        return {};
    return std::chrono::system_clock::time_point(std::chrono::microseconds(stage.latest_finish_us.load()));
}


static std::string_view exchangeKindName(ExchangeDescription::Kind kind)
{
    switch (kind)
    {
        case ExchangeDescription::Kind::Persisted: return "Persisted";
        case ExchangeDescription::Kind::Streaming: return "Streaming";
    }
    UNREACHABLE();
}

DistributedPlanSpans::DistributedPlanSpans(const UUID & unique_query_id, String initial_query_id_,
    const DistributedQueryPlan & plan_, DistributedQueryCancellationPtr cancellation_)
    : plan(plan_)
    , initial_query_id(std::move(initial_query_id_))
    , cancellation(std::move(cancellation_))
    , execution_span("DistributedPlanExecutor::execute")
{
    if (!execution_span.isTraceEnabled())
        return;

    progress = std::make_shared<DistributedPlanStageProgress>(plan);

    /// The shape of the fragment DAG. The plan's maps are unordered, so the edges are sorted to
    /// make the attribute deterministic; each reads `consumer <- producer via exchange (kind)`.
    size_t tasks_count = 0;
    for (const auto & [_, stage] : plan.stages)
        tasks_count += stage.tasks.size();

    VectorWithMemoryTracking<String> edges;
    for (const auto & [consumer, dependencies] : plan.stage_depends_on)
    {
        for (const auto & [producer, exchange_id] : dependencies)
        {
            const auto exchange = plan.exchange_descriptions.find(exchange_id);
            const std::string_view kind = exchange == plan.exchange_descriptions.end() ? "unknown" : exchangeKindName(exchange->second.kind);
            edges.push_back(fmt::format("{} <- {} via {} ({})", consumer, producer, exchange_id, kind));
        }
    }
    std::sort(edges.begin(), edges.end());

    execution_span.addAttribute("clickhouse.distributed.query_id", toString(unique_query_id));
    execution_span.addAttribute("clickhouse.initial_query_id", initial_query_id);
    execution_span.addAttribute("clickhouse.distributed.stages", plan.stages.size());
    execution_span.addAttribute("clickhouse.distributed.tasks", tasks_count);
    execution_span.addAttribute("clickhouse.distributed.stage_dependencies", fmt::format("[{}]", fmt::join(edges, "; ")));
    execution_span.addAttribute("clickhouse.distributed.final_result_stream", plan.final_result_stream_name);
}

DistributedPlanSpans::~DistributedPlanSpans()
{
    finish();
}

void DistributedPlanSpans::setExecuteLocally(bool execute_locally, std::optional<size_t> hosts)
{
    if (!execution_span.isTraceEnabled())
        return;

    execution_span.addAttribute("clickhouse.distributed.execute_locally", execute_locally ? 1 : 0);
    if (hosts)
        execution_span.addAttribute("clickhouse.distributed.hosts", *hosts);
}

OpenTelemetry::ParentSpanGuard DistributedPlanSpans::executionScope() const
{
    return OpenTelemetry::ParentSpanGuard(execution_span.getSpanId());
}

String DistributedPlanSpans::dependsOnAttribute(const String & stage_name) const
{
    const auto it = plan.stage_depends_on.find(stage_name);
    if (it == plan.stage_depends_on.end())
        return {};

    VectorWithMemoryTracking<String> producers;
    for (const auto & [producer, _] : it->second)
        producers.push_back(producer);
    std::sort(producers.begin(), producers.end());
    return fmt::format("[{}]", fmt::join(producers, ", "));
}

OpenTelemetry::ParentSpanGuard DistributedPlanSpans::startStage(const String & stage_name, const DistributedQueryStage & stage)
{
    if (!execution_span.isTraceEnabled())
        return OpenTelemetry::ParentSpanGuard(0);

    /// Opened while the execution span is the parent on this thread (see `executionScope`).
    auto span = std::make_unique<OpenTelemetry::ManualSpan>("DistributedPlanStage::execute");
    if (!span->isTraceEnabled())
        return OpenTelemetry::ParentSpanGuard(0);

    /// The kinds of the exchanges the stage writes to, distinct and sorted; normally one.
    SetWithMemoryTracking<std::string_view> kinds;
    for (const auto & task : stage.tasks)
    {
        for (const auto & output_stream : task.output_exchange_streams)
        {
            const auto exchange = plan.exchange_descriptions.find(output_stream.exchange_id);
            if (exchange != plan.exchange_descriptions.end())
                kinds.insert(exchangeKindName(exchange->second.kind));
        }
    }

    span->addAttribute("clickhouse.distributed.stage", stage_name);
    span->addAttribute("clickhouse.distributed.depends_on", dependsOnAttribute(stage_name));
    span->addAttribute("clickhouse.distributed.tasks", stage.tasks.size());
    span->addAttribute("clickhouse.distributed.filter_only", stage.filter_only ? 1 : 0);
    span->addAttribute("clickhouse.exchange.kind", fmt::format("{}", fmt::join(kinds, ", ")));
    span->addAttribute("clickhouse.initial_query_id", initial_query_id);

    const UInt64 span_id = span->getSpanId();
    stage_spans[stage_name] = std::move(span);
    return OpenTelemetry::ParentSpanGuard(span_id);
}

void DistributedPlanSpans::stageFinished(const String & stage_name)
{
    const auto it = stage_spans.find(stage_name);
    if (it == stage_spans.end())
        return;

    /// A stage with no tasks has no end of its own: it ended when it was seen done.
    const auto finish_time = progress->getFinishTime(stage_name).value_or(std::chrono::system_clock::now());
    it->second->finish(OpenTelemetry::SpanStatus::OK, finish_time);
}

void DistributedPlanSpans::finishSucceededStages()
{
    for (const auto & [stage_name, stage_span] : stage_spans)
        if (const auto finish_time = progress->getFinishTime(stage_name))
            stage_span->finish(OpenTelemetry::SpanStatus::OK, *finish_time);
}

void DistributedPlanSpans::executionSucceeded()
{
    /// The stages nobody waits for (filter-only stages, see `waitsForFilterOnlyStages`): close the
    /// spans of those that already ended. The others are closed `UNSET` by `finish`.
    finishSucceededStages();
    execution_span.finish(OpenTelemetry::SpanStatus::OK);
}

void DistributedPlanSpans::finish() noexcept
{
    if (finished)
        return;
    finished = true;

    if (!execution_span.isTraceEnabled())
        return;

    /// A stage span still open here belongs to a stage that did not finish: the query failed or was
    /// cancelled. Not `ERROR`: the failure is recorded on the execution span, and the stage being
    /// waited on when it surfaced is not necessarily the one that failed.
    for (auto & [_, stage_span] : stage_spans)
        stage_span->finish();

    /// `executionSucceeded` finished the span with `OK` when the last stage ended; here the span is still
    /// open only when the execution did not get that far. The first `finish` wins, so an outcome recorded
    /// there is not overwritten. A cancellation by the pipeline (the client stopped reading) is not
    /// a failure of the distributed query: the span is left `UNSET` and says why.
    if (const std::exception_ptr failure = cancellation->getFailure())
    {
        execution_span.finish(OpenTelemetry::SpanStatus::ERROR, getExceptionMessage(failure, /*with_stacktrace=*/ false));
    }
    else if (cancellation->isCancelled())
    {
        execution_span.addAttribute("clickhouse.distributed.cancelled", 1);
        execution_span.finish();
    }
    else
    {
        execution_span.finish();
    }
}

}
