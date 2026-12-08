#pragma once

#include <Processors/QueryPlan/PlanStepIndex.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <memory>

namespace DB
{

/// The profile of a processor, for `system.processors_profile_log` and for the statistics of
/// `EXPLAIN ANALYZE`. It keeps the values of `IProcessor`, and the log converts the step index and the
/// times to its columns.
struct ProcessorsProfileLogInfo
{
    UInt64 id = 0;
    VectorWithMemoryTracking<UInt64> parent_ids;
    UInt64 plan_step_index = PlanStepIndex::NONE;
    String plan_step_name;
    String plan_step_description;
    UInt64 plan_group = 0;
    String processor_uniq_id;
    String step_uniq_id;
    String processor_name;
    UInt64 elapsed_ns = 0;
    UInt64 input_wait_elapsed_ns = 0;
    UInt64 output_wait_elapsed_ns = 0;
    UInt64 input_rows = 0;
    UInt64 input_bytes = 0;
    UInt64 output_rows = 0;
    UInt64 output_bytes = 0;
};

/// The profiles of the processors that the executor removed from a pipeline during execution
/// (see `QueryPipeline`).
using RemovedProcessorProfiles = VectorWithMemoryTracking<ProcessorsProfileLogInfo>;
using RemovedProcessorProfilesPtr = std::shared_ptr<RemovedProcessorProfiles>;

}
