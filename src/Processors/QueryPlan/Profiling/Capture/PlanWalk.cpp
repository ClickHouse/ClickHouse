#include <Processors/QueryPlan/Profiling/Capture/PlanWalk.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

PlanWalk PlanWalk::of(const QueryPlan & plan, bool only_built_child_plans)
{
    PlanWalk walk;

    if (!plan.isInitialized())
        return walk;

    auto * root = plan.getRootNode();
    if (!root || !root->step)
        return walk;

    walk.plan = &plan;
    walk.root_id = root->step->getStepIndex();

    VectorWithMemoryTracking<QueryPlan::Node *> to_visit{root};

    /// The step each index was found at. A step is reached again where a child plan is held by more
    /// than one step, and is not walked twice.
    UnorderedMapWithMemoryTracking<UInt64, const IQueryPlanStep *> step_by_index;

    while (!to_visit.empty())
    {
        auto * node = to_visit.back();
        to_visit.pop_back();

        auto & step = *node->step;
        const UInt64 index = step.getStepIndex();

        /// A step built outside of any query has no identity to key it by: it would collide with
        /// every other such step.
        if (index == PlanStepIndex::NONE)
        {
            PlanWalk empty;
            empty.has_step_without_index = true;
            return empty;
        }

        const auto [it, inserted] = step_by_index.try_emplace(index, &step);
        if (!inserted)
        {
            if (it->second == &step)
                continue;

            /// The steps of a query are numbered by one counter, so this is a bug. Keyed by the
            /// index, the plan could make a step its own descendant, and reading it would not end.
            chassert(false, "two steps of a plan have the same index");
            return {};
        }

        VisitedStep visited;
        visited.id = index;
        visited.step = &step;

        for (auto * child : node->children)
        {
            if (!child || !child->step)
                continue;
            visited.children.push_back(child->step->getStepIndex());
            to_visit.push_back(child);
        }

        for (auto * child_plan : only_built_child_plans ? step.getBuiltChildPlans() : step.getChildPlans(/*for_explain=*/ false))
        {
            if (!child_plan || !child_plan->isInitialized())
                continue;
            auto * child_root = child_plan->getRootNode();
            if (!child_root || !child_root->step)
                continue;
            visited.children.push_back(child_root->step->getStepIndex());
            to_visit.push_back(child_root);
        }

        walk.steps.push_back(std::move(visited));
    }

    return walk;
}

}
