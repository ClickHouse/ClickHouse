#include <Interpreters/allocateCPUSlots.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Common/ConcurrencyControl.h>
#include <Common/CurrentThread.h>
#include <Common/Scheduler/CPULeaseAllocation.h>
#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/Workload/IWorkloadEntityStorage.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool opentelemetry_trace_cpu_scheduling;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsString workload;
}

SlotAllocationPtr allocateCPUSlots(size_t num_threads, bool lazy_allocation, bool blocking, CPUSlotPreemptionCallbacks callbacks)
{
    // The first thread is called master thread.
    // It is NOT the thread that handles async tasks (unless query has max_threads=1).
    // It spawns the other (worker) threads and is never downscaled, although it can be preempted.
    const auto master_threads = 1uz;

    // Under lazy allocation, request only `master_threads` at startup and let the consumer
    // grow the ceiling via `setMax` as it actually has parallelizable work.
    const SlotCount initial_max = lazy_allocation ? master_threads : num_threads;

    // If a CPU resource is declared, all threads are scheduled by the workload scheduler through a CPU lease.
    // Otherwise `ConcurrencyControl` is used, and the master thread is granted immediately.
    auto query_context = CurrentThread::tryGetQueryContext();
    if (query_context && !query_context->getSettingsRef()[Setting::use_concurrency_control])
        return std::make_shared<GrantedAllocation>(num_threads);

    ResourceLink cpu_link;
    bool workload_cpu_scheduling_is_enabled = false;

    if (query_context)
    {
        /// Hold a shared_ptr to keep the storage alive for the duration of this call.
        /// The storage can be destroyed during server shutdown while a query is still
        /// in pipeline initialization, causing a use-after-free of the internal mutex.
        auto workload_storage = query_context->getWorkloadEntityStoragePtr();
        if (workload_storage)
        {
            String cpu_resource_name = workload_storage->getCPUResourceName();
            if (!cpu_resource_name.empty())
            {
                cpu_link = query_context->getWorkloadClassifier()->get(cpu_resource_name);
                workload_cpu_scheduling_is_enabled = true;
            }
            // A link of another unit comes from a resource being recreated with another cost unit: it is not scheduled
            if (cpu_link.unit != CostUnit::CPUNanosecond)
                cpu_link.reset();
        }
    }

    if (!workload_cpu_scheduling_is_enabled)
    {
        /// Allocate CPU slots from concurrency control with guaranteed master thread slot.
        return ConcurrencyControl::instance().allocate(master_threads, initial_max);
    }

    if (!cpu_link) // Only use resource scheduler if the resource link is specified, otherwise unlimited
        return std::make_shared<GrantedAllocation>(num_threads);

    /// Allocate CPU slots through resource scheduler
    const auto & settings = query_context->getSettingsRef();
    auto quantum_ns = std::max<UInt64>(10, query_context->getCPUSlotQuantum());
    return std::make_shared<CPULeaseAllocation>(num_threads, cpu_link,
        CPULeaseSettings
        {
            .quantum_ns = static_cast<ResourceCost>(quantum_ns),
            .report_ns = static_cast<ResourceCost>(quantum_ns / 10),
            .preemption_timeout = std::chrono::milliseconds(blocking ? query_context->getCPUSlotPreemptionTimeout() : 0),
            .on_preempt = std::move(callbacks.on_preempt),
            .on_resume = std::move(callbacks.on_resume),
            .workload = settings[Setting::workload],
            .parking_enabled = query_context->getCPUSlotParking(),
            .trace_cpu_scheduling = settings[Setting::opentelemetry_trace_cpu_scheduling],
        },
        initial_max);
}

}
