#pragma once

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
    /// `query_context_` is the context of the query whose plan this captures, which owns this.
    QueryPlanLogCapture(CollectedStatistics collected_, ContextWeakPtr query_context_)
        : collected(collected_)
        , query_context(std::move(query_context_))
    {
    }

    ~QueryPlanLogCapture();

    /// Whether this query should have its plan captured. `query` is the text of the query as the
    /// client sent it, before `query_masking_rules` were applied.
    static bool canCapturePlan(const ContextPtr & context, const ASTPtr & ast, std::string_view query, bool internal);

    /// What the settings of a logged query ask its plan to collect beyond the default statistics.
    static CollectedStatistics collectedStatisticsFromSettings(const Settings & settings);

    /// Reports why a query that asked for its plan is not going to get one.
    static void declineCapture(const ContextPtr & context, const char * reason);

    /// Records the hash of the shape of the plan (see `hashQueryPlanShape`), which the captured plan
    /// carries. Called before the pipeline is built, like the pretty names are read: building it
    /// moves the `ActionsDAG` out of every expression step, and the hash is derived from them.
    void captureShapeHash(const QueryPlan & plan);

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
    const CollectedStatistics collected;

    /// Weak, since the context owns this. The shape hash names the temporary tables by the names they have in it.
    const ContextWeakPtr query_context;

    /// The plan, as values. Taken when the structure is captured and valid from then on, so the
    /// plan itself is not kept: it belongs to the interpreter and dies whenever that does.
    std::optional<CapturedPlan> captured;

    /// Taken before the pipeline is built, and put into `captured` once it exists.
    std::optional<UInt64> shape_hash;
};
}
