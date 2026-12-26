#pragma once

#include <Processors/QueryPlan/QueryPlanStepRegistry.h>

namespace DB
{
void registerReadNothingStep(QueryPlanStepRegistry & registry);
}

/// The registry is process-wide and rejects a second registration of a step with `LOGICAL_ERROR`, which aborts a debug or
/// sanitizer build. A test file that needs `ReadNothing` calls this function, so the step is registered only once for the
/// whole binary.
inline void tryRegisterReadNothingStep()
{
    static struct Register { Register() { DB::registerReadNothingStep(DB::QueryPlanStepRegistry::instance()); } } registered;
}
