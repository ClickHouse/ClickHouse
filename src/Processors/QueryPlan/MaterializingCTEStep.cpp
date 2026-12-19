#include <Planner/Utils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>

#include <Analyzer/TableNode.h>
#include <Analyzer/traverseQueryTree.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>

#include <Common/StackWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{

extern const int LOGICAL_ERROR;

}

namespace
{

constexpr ITransformingStep::Traits getMaterializingCTETraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = true,
            .preserves_number_of_streams = false,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

}

MaterializingCTEStep::MaterializingCTEStep(
    SharedHeader input_header_,
    MaterializedCTEWeakPtr materialized_cte_
)
    : ITransformingStep(std::move(input_header_), std::make_shared<const Block>(Block{}), getMaterializingCTETraits())
    , materialized_cte(std::move(materialized_cte_))
{
}

void MaterializingCTEStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    auto cte = materialized_cte.lock();
    if (!cte)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Materialized CTE was destroyed before a pipeline was built for its plan");

    pipeline.addMaterializingCTETransform(getOutputHeader(), std::move(cte));
}

void MaterializingCTEStep::describeActions([[maybe_unused]] JSONBuilder::JSONMap & map) const
{
}

void MaterializingCTEStep::describeActions([[maybe_unused]] FormatSettings & settings) const
{
}

MaterializingCTEsStep::MaterializingCTEsStep(SharedHeaders input_headers_, VectorWithMemoryTracking<MaterializedCTEPtr> ctes_)
    : ctes(std::move(ctes_))
{
    input_headers = std::move(input_headers_);
    output_header = input_headers.front();
}

QueryPipelineBuilderPtr MaterializingCTEsStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &)
{
    if (pipelines.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MaterializingCTEsStep cannot be created with no inputs");

    auto main_pipeline = std::move(pipelines.front());
    if (pipelines.size() == 1)
        return main_pipeline;

    pipelines.erase(pipelines.begin());

    QueryPipelineBuilder delayed_pipeline;
    if (pipelines.size() > 1)
    {
        QueryPipelineProcessorsCollector collector(delayed_pipeline, this);
        delayed_pipeline = QueryPipelineBuilder::unitePipelines(std::move(pipelines));
        processors = collector.detachProcessors();
    }
    else
        delayed_pipeline = std::move(*pipelines.front());

    QueryPipelineProcessorsCollector collector(*main_pipeline, this);
    main_pipeline->addPipelineBefore(std::move(delayed_pipeline));
    auto added_processors = collector.detachProcessors();
    processors.insert(processors.end(), added_processors.begin(), added_processors.end());

    return main_pipeline;
}

DelayedMaterializingCTEsStep::DelayedMaterializingCTEsStep(
    SharedHeader input_header,
    VectorWithMemoryTracking<MaterializedCTEPtr> ctes_
)
    : ctes(std::move(ctes_))
{
    input_headers = {input_header};
    output_header = std::move(input_header);
}

QueryPipelineBuilderPtr DelayedMaterializingCTEsStep::updatePipeline(QueryPipelineBuilders, const BuildQueryPipelineSettings &)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Cannot build pipeline in DelayedMaterializingCTEs. This step should be optimized out.");
}

void DelayedMaterializingCTEsStep::optimizePlans(
    const QueryPlanOptimizationSettings & optimization_settings, const MaterializedCTESet & outer_ctes)
{
    for (const auto & cte : ctes)
    {
        /// The plan is absent when `makePlansForCTEs` already moved it out, or when the
        /// reference reached this list before its plan was built. Skipping before the
        /// claim leaves the flag for whoever holds the plan, so that plan is optimized.
        if (!cte->plan)
            continue;

        /// Multiple `DelayedMaterializingCTEsStep` instances can reference the
        /// same `MaterializedCTE` (e.g. a UNION-level step plus one per UNION
        /// branch, all planted by `addBuildSubqueriesForMaterializedCTEsIfNeeded`).
        /// The first step to reach this CTE in `resolveMaterializingCTEs`'s
        /// pass 1 claims the optimize call; subsequent steps skip. Pattern
        /// parallel to the `is_materialization_planned` claim in
        /// `makePlansForCTEs`.
        if (cte->is_plan_optimized.exchange(true))
            continue;

        /// A runtime set inside the writer must not claim a dependency gated above this level.
        removeDelayedMaterializingCTEsStepFor(*cte->plan, outer_ctes);
        cte->plan->optimize(optimization_settings);
    }
}

bool DelayedMaterializingCTEsStep::eraseCTEs(const MaterializedCTESet & ctes_to_erase)
{
    std::erase_if(ctes, [&](const MaterializedCTEPtr & cte) { return ctes_to_erase.contains(cte); });
    return ctes.empty();
}

VectorWithMemoryTracking<DelayedMaterializingCTEsStep::ClaimedCTE> DelayedMaterializingCTEsStep::makePlansForCTEs(DelayedMaterializingCTEsStep && step)
{
    VectorWithMemoryTracking<ClaimedCTE> claimed;
    for (auto & materialized_cte : step.ctes)
    {
        /// Every claimed entry carries a plan, so the attach site can dereference it. Skipping
        /// before the claim leaves the flag for whoever holds the subquery that will plan it.
        if (!materialized_cte->plan)
            continue;

        if (materialized_cte->is_materialization_planned.exchange(true))
            continue;

        /// The plan was already optimized in the first traversal of
        /// `resolveMaterializingCTEs`. Calling `optimize` again here would
        /// duplicate the recursive `buildSetInplace` work and is no longer
        /// the right place to do it — by the time we reach this point any
        /// safety-net `DelayedMaterializingCTEsStep` inside an IN-subquery
        /// plan that actually needed to claim the CTE has already done so.
        ///
        /// The CTE handle travels with its plan so that the step which
        /// attaches the plan also becomes the CTE's owner: the plan holds
        /// only a weak back-reference (`MaterializingCTEStep`), and CTEs
        /// claimed elsewhere must stay out of this list.
        claimed.push_back({materialized_cte, std::move(materialized_cte->plan)});
    }
    return claimed;
}

void removeDelayedMaterializingCTEsStepFor(QueryPlan & plan, const MaterializedCTESet & ctes_to_remove)
{
    if (ctes_to_remove.empty())
        return;

    /// Remember the enclosing gates even if this plan has no matching step itself:
    /// its nested sets are still held separately by `DelayedCreatingSetsStep`.
    plan.addOuterMaterializedCTEs(ctes_to_remove);

    /// Strip any `DelayedMaterializingCTEsStep` chain at the root via
    /// `replaceRootNode`. We loop because consecutive root-level safety-nets
    /// can be stacked (one per dependency level when
    /// `addBuildSubqueriesForMaterializedCTEsIfNeeded` pushes one step per
    /// `ctes_by_level` entry).
    while (true)
    {
        auto * root = plan.getRootNode();
        if (!root)
            return;
        auto * delayed = typeid_cast<DelayedMaterializingCTEsStep *>(root->step.get());
        if (!delayed || !delayed->eraseCTEs(ctes_to_remove))
            break;
        if (root->children.size() != 1)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected DelayedMaterializingCTEsStep to have exactly one child, got {}",
                root->children.size());
        plan.replaceRootNode(root->children.front());
    }

    auto * root = plan.getRootNode();
    if (!root)
        return;

    /// Walk every node below the root; for each child pointer, while the
    /// referenced child is a `DelayedMaterializingCTEsStep` that must go,
    /// replace the pointer with its single grandchild. The orphaned step's
    /// `Node` remains in `QueryPlan::nodes` (memory is owned by the list) but
    /// is no longer reachable from the root.
    StackWithMemoryTracking<QueryPlan::Node *> stack;
    stack.push(root);
    while (!stack.empty())
    {
        auto * node = stack.top();
        stack.pop();

        for (auto & child : node->children)
        {
            while (auto * delayed = typeid_cast<DelayedMaterializingCTEsStep *>(child->step.get()))
            {
                if (!delayed->eraseCTEs(ctes_to_remove))
                    break;
                if (child->children.size() != 1)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Expected DelayedMaterializingCTEsStep to have exactly one child, got {}",
                        child->children.size());
                child = child->children.front();
            }
        }

        for (auto * child : node->children)
            stack.push(child);
    }
}

MaterializedCTESet collectMaterializedCTEsFromQueryTree(const QueryTreeNodePtr & node)
{
    MaterializedCTESet result;
    if (!node)
        return result;

    traverseQueryTree(node, Everything{},
        [&](const QueryTreeNodePtr & current_node)
        {
            if (const auto * table_node = current_node->as<TableNode>())
            {
                if (auto cte = table_node->getMaterializedCTE())
                    result.insert(std::move(cte));
            }
        });

    return result;
}

}
