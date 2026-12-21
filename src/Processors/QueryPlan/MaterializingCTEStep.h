#pragma once

#include <Interpreters/MaterializedCTE.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <unordered_set>

namespace DB
{

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

using MaterializedCTESet = UnorderedSetWithMemoryTracking<MaterializedCTEPtr>;

/// The right of one plan to write a materialized CTE (`is_materialization_planned`). It is kept with the resources of
/// the plan that writes the CTE and then of its pipeline. If they are destroyed before the CTE is built, the claim is
/// given back, so that the next reference plans and writes the CTE instead of reading it with no writer.
struct MaterializedCTEClaim final : public ICustomResourceHolder
{
    /// Takes the claim if no other plan holds it.
    explicit MaterializedCTEClaim(MaterializedCTEPtr cte_);
    ~MaterializedCTEClaim() override;

    const MaterializedCTEPtr cte;
    const bool is_taken;
};

class MaterializingCTEStep : public ITransformingStep
{
public:
    explicit MaterializingCTEStep(
        SharedHeader input_header_,
        MaterializedCTEWeakPtr materialized_cte_
    );

    [[nodiscard]] String getName() const override { return "MaterializingCTE"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

private:

    void updateOutputHeader() override {} // Output header should stay empty.

    /// Weak on purpose: this step is appended to `materialized_cte->plan`, so a strong handle
    /// would make the CTE keep itself alive with no external holder - and a query dying before
    /// `resolveMaterializingCTEs` claims the plan would leak the graph, and the table references
    /// it carries, for the life of the process. `StorageMemory::materialized_cte` is weak for
    /// the same reason.
    MaterializedCTEWeakPtr materialized_cte;
};


class MaterializingCTEsStep : public IQueryPlanStep
{
public:
    MaterializingCTEsStep(SharedHeaders input_headers_, VectorWithMemoryTracking<MaterializedCTEPtr> ctes_);

    [[nodiscard]] String getName() const override { return "MaterializingCTEs"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &) override;

private:
    void updateOutputHeader() override { output_header = getInputHeaders().front(); }

    /// This step replaces `DelayedMaterializingCTEsStep` once the CTE plans have been claimed
    /// and hung below it, so it takes over that step's role as the owner keeping the CTEs alive
    /// until the pipeline is built. Holds exactly the CTEs whose plans hang below this node -
    /// a CTE claimed by someone else is owned by whoever attached its plan.
    VectorWithMemoryTracking<MaterializedCTEPtr> ctes;
};


/// Stores pre-built CTE plans and materializes them lazily during query plan
/// optimization. This is the analogue of `DelayedCreatingSetsStep` for materialized CTEs.
///
/// The step cannot build a pipeline directly and must be converted to
/// `MaterializingCTEsStep` during the `addStepsToBuildSets` optimization pass.
///
/// Using a delayed step (rather than eagerly inserting `MaterializingCTEsStep`)
/// lets `addPlansForMaterializingCTEs` skip CTEs whose `is_planned` flag is
/// already set — which happens when `buildOrderedSetInplace` already executed the
/// CTE as part of primary-key index analysis before the main plan runs.
class DelayedMaterializingCTEsStep final : public IQueryPlanStep
{
public:

    DelayedMaterializingCTEsStep(SharedHeader input_header, VectorWithMemoryTracking<MaterializedCTEPtr> ctes_);

    [[nodiscard]] String getName() const override { return "DelayedMaterializingCTEs"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders, const BuildQueryPipelineSettings &) override;

    /// A CTE claimed by `makePlansForCTEs`: the pre-built plan to hang below the
    /// `MaterializingCTEsStep` that replaces this step, paired with the strong handle
    /// that keeps the CTE alive for as long as that plan exists. The pairing is what
    /// lets the replacing step own exactly the CTEs it materializes - the plan itself
    /// refers back to the CTE only weakly, see `MaterializingCTEStep::materialized_cte`.
    struct ClaimedCTE
    {
        MaterializedCTEPtr cte;
        std::unique_ptr<QueryPlan> plan;
        /// Gives the claim back if the plan is dropped before it writes the CTE.
        std::shared_ptr<MaterializedCTEClaim> claim;
    };

    /// Returns the subset of pre-built CTE plans that still need to be executed,
    /// atomically marking each as materialized. CTEs already marked are skipped.
    /// The plans must have already been optimized via `optimizePlans` in the
    /// first traversal of `resolveMaterializingCTEs`.
    static VectorWithMemoryTracking<ClaimedCTE> makePlansForCTEs(DelayedMaterializingCTEsStep && step);

    /// Optimize each owned CTE's pre-built plan. Called by
    /// `resolveMaterializingCTEs`'s first traversal; the matching second
    /// traversal then calls `makePlansForCTEs` to claim and attach.
    /// Safe to call even after `makePlansForCTEs` has moved a CTE's plan
    /// out — the per-CTE check `if (cte->plan)` makes the call a no-op
    /// for CTEs whose plan has already been claimed (which happens when a
    /// recursive `buildSetInplace` claims the same CTE first).
    void optimizePlans(const QueryPlanOptimizationSettings & optimization_settings);

    /// Drop the CTEs in `ctes_to_erase` from this step, so that it no longer
    /// claims them. Returns true if the step is left owning nothing, i.e. the
    /// node can be spliced out of the plan.
    bool eraseCTEs(const MaterializedCTESet & ctes_to_erase);

private:
    void updateOutputHeader() override { output_header = getInputHeaders().front(); }

    VectorWithMemoryTracking<MaterializedCTEPtr> ctes;
};

/// Strip every `DelayedMaterializingCTEsStep` node from `plan`'s tree, at
/// any depth. Called from `DelayedCreatingSetsStep::makePlansForSets` when
/// attaching a pre-built IN-subquery plan for runtime set construction; the
/// strip forces the outer query plan to win `is_materialization_planned`
/// for every referenced CTE so the outer `MaterializingCTEsStep`'s
/// `DelayedPortsProcessor` becomes the single point that gates every
/// reader. Nested `DelayedCreatingSetsStep` source plans (held in
/// `subqueries`, not in the immediate node tree) are not touched.
void removeAllDelayedMaterializingCTEsStep(QueryPlan & plan);

/// Same as `removeAllDelayedMaterializingCTEsStep`, but restricted to the CTEs
/// in `ctes_to_remove`: a step that also owns CTEs outside that set keeps those
/// and stays in the plan. Used by `ReadFromMerge` and the parallel replicas local
/// plan to stop a nested plan from claiming a CTE that the outer query references
/// as well - see the comments at the call sites.
void removeDelayedMaterializingCTEsStepFor(QueryPlan & plan, const MaterializedCTESet & ctes_to_remove);

/// Every materialized CTE reachable from `node`. Pointer identity is what matters:
/// all references to one CTE - including the ones a child plan resolves by name to
/// the CTE's temporary `StorageMemory` - share the same `MaterializedCTE` object.
MaterializedCTESet collectMaterializedCTEsFromQueryTree(const QueryTreeNodePtr & node);

}
