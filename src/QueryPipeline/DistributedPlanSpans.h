#pragma once

#include <Core/UUID.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>

namespace DB
{

struct DistributedQueryPlan;
struct DistributedQueryStage;
class DistributedQueryCancellation;
using DistributedQueryCancellationPtr = std::shared_ptr<DistributedQueryCancellation>;

/// When the tasks of each stage of a distributed plan succeed, for the spans of the stages. The executors report into it from
/// the threads of in-process tasks and from the status polls of `RemoteTaskTracker`, and the thread driving the executor
/// reads it. Lock-free and never calls back, so a caller can report while holding its own lock. Exists only when the query
/// is traced.
class DistributedPlanStageProgress
{
public:
    /// The number of tasks of every stage, from the plan.
    explicit DistributedPlanStageProgress(const DistributedQueryPlan & plan);

    /// A task of `stage_name` succeeded now. Callable from any thread.
    void taskSucceeded(const String & stage_name) noexcept;

    /// When the last task of `stage_name` ended, once every task of the stage has succeeded. Empty otherwise, and for a
    /// stage without tasks.
    [[nodiscard]] std::optional<std::chrono::system_clock::time_point> getFinishTime(const String & stage_name) const;

private:
    struct Stage
    {
        explicit Stage(size_t tasks_) : tasks(tasks_) {}

        const size_t tasks;
        std::atomic<size_t> succeeded_tasks = 0;
        /// The latest end of a task, in microseconds since the epoch. Stored before the task is counted, so it is
        /// complete once every task is counted.
        std::atomic<Int64> latest_finish_us = 0;
    };

    /// Filled in the constructor and not changed afterwards, so the lookups need no lock.
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<Stage>> stages;
};

using DistributedPlanStageProgressPtr = std::shared_ptr<DistributedPlanStageProgress>;

/// The spans of a distributed plan on the initiator: `DistributedPlanExecutor::execute` for the whole execution, with the
/// shape of the fragment DAG in its attributes, and under it one `DistributedPlanStage::execute` per stage, from the start
/// of the stage to the end of its last task. Used only by the thread driving the executor, which the caller serializes.
/// When the query is not traced, the cost is one `ManualSpan` construction, and every method returns at once.
class DistributedPlanSpans
{
public:
    /// `initial_query_id` is the query id of the spans' `clickhouse.initial_query_id` attribute.
    DistributedPlanSpans(const UUID & unique_query_id, String initial_query_id_, const DistributedQueryPlan & plan_,
        DistributedQueryCancellationPtr cancellation_);

    /// Calls `finish`, so the spans end even if the owner did not stop the execution.
    ~DistributedPlanSpans();

    /// Null when the query is not traced; the executors report the tasks that succeed into it.
    [[nodiscard]] const DistributedPlanStageProgressPtr & getStageProgress() const { return progress; }

    /// `hosts` is the number of hosts the tasks run on, for tasks dispatched to stateless workers.
    void setExecuteLocally(bool execute_locally, std::optional<size_t> hosts = {});

    /// The execution span is the parent of what is opened in the scope: the stage spans and the batches sent to workers.
    [[nodiscard]] OpenTelemetry::ParentSpanGuard executionScope() const;

    /// Opens the span of the stage, the parent in the scope: in-process tasks started in it attach to it.
    [[nodiscard]] OpenTelemetry::ParentSpanGuard startStage(const String & stage_name, const DistributedQueryStage & stage);

    /// The executor saw the stage end: its span ends `OK`, at the end of its last task.
    void stageFinished(const String & stage_name);

    /// Ends `OK` the spans of the stages whose tasks all succeeded, at the end of their last task: the stages nobody waits
    /// for, and the stages that ended before the execution stops.
    void finishSucceededStages();

    /// Every stage the execution waits for ended without a failure: the execution span ends `OK`.
    void executionSucceeded();

    /// Ends the spans still open: the stages `UNSET`, and the execution span with the outcome recorded in the
    /// cancellation. Only the first call has an effect.
    void finish() noexcept;

private:
    /// The producer stages of `stage_name`, sorted, for its `clickhouse.distributed.depends_on` attribute.
    [[nodiscard]] String dependsOnAttribute(const String & stage_name) const;

    const DistributedQueryPlan & plan;
    const String initial_query_id;
    const DistributedQueryCancellationPtr cancellation;

    /// Manual because the executor is created, driven and destroyed on different pipeline threads.
    OpenTelemetry::ManualSpan execution_span;
    /// One per started stage. Empty when the query is not traced.
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<OpenTelemetry::ManualSpan>> stage_spans;
    DistributedPlanStageProgressPtr progress;
    bool finished = false;
};

}
