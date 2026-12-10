#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool log_processors_profiles;
    extern const SettingsBool opentelemetry_trace_processors;
}

namespace Runtime::V2
{

ExecutionOptions makeExecutionOptions(QueryStatusPtr process_list_element)
{
    ExecutionOptions options;
    if (process_list_element)
    {
        const auto & context = process_list_element->getContext();
        const auto & settings = context->getSettingsRef();
        options.profile_processors = settings[Setting::log_processors_profiles] && context->getProcessorsProfileLog();
        options.trace_processors = settings[Setting::opentelemetry_trace_processors];
        options.memory_reservation = process_list_element->getMemoryReservation();
        options.memory_tracker = process_list_element->getMemoryTracker();
    }
    options.process_list_element = std::move(process_list_element);
    return options;
}

void reportReadProgress(const ExecutionOptions & options, IProcessor & processor)
{
    if (!options.read_progress_callback)
        return;

    auto progress = processor.getReadProgress();
    if (!progress)
        return;

    if (progress->counters.total_rows_approx)
        options.read_progress_callback->addTotalRowsApprox(progress->counters.total_rows_approx);

    if (progress->counters.total_bytes)
        options.read_progress_callback->addTotalBytes(progress->counters.total_bytes);

    if (!options.read_progress_callback->onProgress(progress->counters.read_rows, progress->counters.read_bytes, progress->limits))
        processor.cancel();
}

}

}
