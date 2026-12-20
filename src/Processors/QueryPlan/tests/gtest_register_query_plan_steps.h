#pragma once

#include <Processors/QueryPlan/QueryPlanStepRegistry.h>

/// The registry is process-wide and rejects a second registration of a step with `LOGICAL_ERROR`, which aborts a debug or
/// sanitizer build. So every test file registers the steps of the server with this function, which registers them only
/// once for the whole binary. A test registers only its own test steps (with names that the server does not use) itself.
inline void tryRegisterAllPlanSteps()
{
    static struct Register { Register() { DB::QueryPlanStepRegistry::registerPlanSteps(); } } registered;
}

/// For the test files that need only `ReadNothing`.
inline void tryRegisterReadNothingStep()
{
    tryRegisterAllPlanSteps();
}
