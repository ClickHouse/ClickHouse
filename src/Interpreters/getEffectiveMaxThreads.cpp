#include <Interpreters/getEffectiveMaxThreads.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Common/ConcurrencyControl.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/Scheduler/CPULeaseAllocation.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 max_threads_min_free_memory_per_thread;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsBool use_concurrency_control_for_max_threads;
    extern const SettingsString workload;
}

QueryMaxThreadsSnapshot::Values QueryMaxThreadsSnapshot::take(const Context & context)
{
    /// Only the queries of the same workload planned for more than one thread compete for its slots.
    /// The parts of a query (e.g. a subquery with its own settings) are scheduled in the workload of its query context.
    ContextPtr query_context;
    if (context.hasQueryContext())
        query_context = context.getQueryContext();
    const String & workload = (query_context ? *query_context : context).getSettingsRef()[Setting::workload];
    return {getServerFreeMemory(), ConcurrencyControl::instance().getFairShare(CPULeaseAllocation::getMultiThreadCount(workload))};
}

const QueryMaxThreadsSnapshot::Values & QueryMaxThreadsSnapshot::get(const Context & context)
{
    std::call_once(once, [&] { values = take(context); });
    return values;
}

namespace
{

/// A context that is not a query context (e.g. the global context) has no snapshot: it reads the current state.
QueryMaxThreadsSnapshot::Values getValues(const Context & context)
{
    if (const auto & snapshot = context.getQueryMaxThreadsSnapshot())
        return snapshot->get(context);
    return QueryMaxThreadsSnapshot::take(context);
}

}

size_t limitThreadsByFreeMemory(const Context & context, size_t threads, UInt64 min_free_per_thread)
{
    return getMaxThreadsForFreeMemory(threads, min_free_per_thread, getValues(context).free_memory);
}

size_t getEffectiveMaxThreads(const Context & context)
{
    /// Taken even when not needed here, so that the parts of the query planned later use the same values.
    const auto values = getValues(context);

    const Settings & settings = context.getSettingsRef();
    size_t max_threads = getMaxThreadsForFreeMemory(settings[Setting::max_threads], settings[Setting::max_threads_min_free_memory_per_thread], values.free_memory);

    /// An explicitly set `max_threads` is respected as is.
    if (max_threads <= 1 || !settings[Setting::max_threads].is_auto
        || !settings[Setting::use_concurrency_control] || !settings[Setting::use_concurrency_control_for_max_threads])
        return max_threads;

    size_t fair_share = values.cpu_share;
    if (fair_share >= max_threads)
        return max_threads;

    LOG_TRACE(getLogger("ConcurrencyControl"), "Lower number of threads for query to the fair share of CPU slots {} ({} requested)", fair_share, max_threads);
    return fair_share;
}

}
