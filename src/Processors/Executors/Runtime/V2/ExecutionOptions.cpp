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

    const auto & counters = progress->counters;

    if (counters.total_rows_approx)
        options.read_progress_callback->addTotalRowsApprox(counters.total_rows_approx);

    if (counters.total_bytes)
        options.read_progress_callback->addTotalBytes(counters.total_bytes);

    const bool has_progress = counters.read_rows != 0 || counters.read_bytes != 0 || counters.total_rows_approx != 0 || counters.total_bytes != 0;
    if (has_progress && !options.read_progress_callback->onProgress(counters.read_rows, counters.read_bytes, progress->limits))
        processor.cancel();
}

void reportReadProgress(const ExecutionOptions & options, Processors & processors)
{
    for (const auto & processor : processors)
        reportReadProgress(options, *processor);
}

}

}
