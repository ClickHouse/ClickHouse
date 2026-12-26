#pragma once

#include <base/types.h>


namespace DB
{

struct PlanWalk;

/// Hashes the shape of the plan: equal for two plans that differ only in their constants. Must be
/// called before the pipeline is built, which moves the `ActionsDAG` out of the steps.
UInt64 hashQueryPlanShape(const PlanWalk & walk);

/// Formats the hash as a fixed-width hex string, since a JSON number cannot hold a `UInt64` exactly.
String formatQueryPlanShapeHash(UInt64 hash);

}
