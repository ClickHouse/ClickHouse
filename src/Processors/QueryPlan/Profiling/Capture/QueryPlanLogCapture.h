#pragma once

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/Profiling/Capture/CapturedPlan.h>
namespace DB
{

class QueryPipeline;
struct Settings;
class StepProfiler;
using StepProfilerPtr = std::shared_ptr<StepProfiler>;

class QueryPlanLogCapture
{
public:
    /// Names of steps, as `IQueryPlanStep::getName` gives them.
    using StepNames = UnorderedSetWithMemoryTracking<String>;

    QueryPlanLogCapture(CollectedStatistics collected_, StepNames steps_to_capture_)
        : collected(collected_)
        , steps_to_capture(std::move(steps_to_capture_))
    {
    }

    ~QueryPlanLogCapture();

    /// Whether this query should have its plan captured. `query` is the text of the query as the
    /// client sent it, before `query_masking_rules` were applied.
    ///
    /// What the plan of the query has is not known yet, so this cannot apply setting
    /// `log_query_plans_with_steps`: `hasStepToCapture` does, once the plan has been built.
    static bool canCapturePlan(const ContextPtr & context, const ASTPtr & ast, std::string_view query, bool internal);

    /// What the settings of a logged query ask its plan to collect beyond the default statistics.
    static CollectedStatistics collectedStatisticsFromSettings(const Settings & settings);

    /// The steps of setting `log_query_plans_with_steps`, one of which a plan must have to be
    /// captured. Empty when any plan is captured.
    static StepNames stepsToCaptureFromSettings(const Settings & settings);

    /// Reports why a query that asked for its plan is not going to get one.
    static void declineCapture(const ContextPtr & context, const char * reason);

    /// Whether the walked plan, its child plans included, has one of the steps of setting
    /// `log_query_plans_with_steps`, which a plan must have to be captured. Reports why when it
    /// has none. Asked once the pipeline has been built, before the structure is captured: only
    /// then does the walk reach the child plans built along the way, as the captured plan does.
    bool hasStepToCapture(const PlanWalk & walk) const;

    /// Records the shape of the plan as values. Called once the pipeline has been built, which is
    /// both the first moment the index analysis and the lazily built child plans exist, and the
    /// last moment the plan does. Nothing after this touches the plan.
    ///
    /// May throw: the caller starting the capture is what keeps a diagnostic from failing a
    /// query that would otherwise have run.
    void capturePlanStructure(const PlanWalk & walk, const PrettyNamesPerPlan & pretty_names, size_t max_description_length);

    /// Forgets the captured plan, so that a query whose profiling could not be set up logs no
    /// plan at all rather than one that can never be given its statistics.
    void dropCapturedPlan();

    /// Records what the pipeline measured. Does not keep the pipeline object, but extracts
    /// the statistics out of it.
    void captureStatistics(QueryPipeline & pipeline);

    /// The captured plan, if there is one. Rendering it is the caller's business: this captures,
    /// and only the places that write a plan out decide in what form.
    [[nodiscard]] const std::optional<CapturedPlan> & getCapturedPlan() const { return captured; }

    /// What the query was asked to collect beyond the default statistics.
    [[nodiscard]] const CollectedStatistics & getCollected() const { return collected; }

private:
    /// Writes the reason a query that asked for its plan is not going to get one.
    static void logDeclined(const char * reason);

    const CollectedStatistics collected;

    /// See `stepsToCaptureFromSettings`.
    const StepNames steps_to_capture;

    /// The plan, as values. Taken when the structure is captured and valid from then on, so the
    /// plan itself is not kept: it belongs to the interpreter and dies whenever that does.
    std::optional<CapturedPlan> captured;
};
}
