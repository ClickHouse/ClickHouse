#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

namespace DB
{

class IQueryPlanStep;
class QueryPlan;

struct VisitedStep
{
    String id;

    /// Children + Child Plans' roots
    VectorWithMemoryTracking<String> children;

    IQueryPlanStep * step = nullptr;

    /// The plan this step belongs to, which is not the root plan for a step inside a child plan.
    /// Pretty names are scoped per plan, so a reader of the step needs to know which scope it is in.
    const QueryPlan * owning_plan = nullptr;
};

/// A structure that represents a query plan, while the plan still alive
struct PlanWalk
{
    const QueryPlan * plan = nullptr;
    String root_id;
    VectorWithMemoryTracking<VisitedStep> steps;

    static PlanWalk of(const QueryPlan & plan, bool only_built_child_plans);
};

}
