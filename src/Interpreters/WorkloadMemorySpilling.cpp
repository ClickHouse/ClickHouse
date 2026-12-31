#include <Interpreters/WorkloadMemorySpilling.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_workload_memory_spilling;
}

bool isSpillingDrivenByWorkload(const Settings & settings)
{
    if (!settings[Setting::enable_workload_memory_spilling])
        return false;

    /// The memory reservation is per query and per server, so a remote server decides by its own reservation
    const auto thread_group = CurrentThread::getGroup();
    if (!thread_group)
        return false;
    const auto query_context = thread_group->query_context.lock();
    if (!query_context)
        return false;
    /// Null also for a query that is no longer in the process list: it has no reservation
    const auto query_status = query_context->getProcessListElementSafe();
    return query_status && query_status->getMemoryReservationForSpilling();
}

}
