#include <Interpreters/WorkloadMemorySpilling.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentThread.h>
#include <Common/Scheduler/MemoryReservation.h>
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
    const auto query_status = query_context->getProcessListElement();
    if (!query_status)
        return false;
    const auto * reservation = query_status->getMemoryReservation();
    return reservation && reservation->isSpillingEnabled();
}

}
