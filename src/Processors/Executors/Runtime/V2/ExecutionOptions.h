#pragma once

#include <Processors/Executors/Runtime/IExecutor.h>
#include <Processors/IProcessor.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <Interpreters/ProcessList.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <Common/MemoryTracker.h>
#include <Common/Scheduler/MemoryReservation.h>

#include <functional>
#include <memory>

namespace DB
{

namespace Runtime::V2
{

struct ExecutionOptions
{
    QueryStatusPtr process_list_element;
    MemoryReservation * memory_reservation = nullptr;
    MemoryTracker * memory_tracker = nullptr;
    ReadProgressCallbackPtr read_progress_callback;
    StepProfilerPtr step_profiler;
    std::function<void()> exception_callback;
    bool profile_processors = false;
    bool trace_processors = false;
};

ExecutionOptions makeExecutionOptions(QueryStatusPtr process_list_element);

void reportReadProgress(const ExecutionOptions & options, IProcessor & processor);
void reportReadProgress(const ExecutionOptions & options, Processors & processors);

}

}
