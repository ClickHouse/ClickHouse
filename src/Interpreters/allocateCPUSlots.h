#pragma once

#include <Common/ISlotControl.h>

#include <functional>

namespace DB
{

/// Callbacks of the CPU lease (see `CPULeaseAllocation`), called with the slot id of a thread preempted by the
/// workload scheduler and of a thread resumed after preemption. `on_grant` is called when a granted slot has no thread;
/// it runs in the scheduler thread, so it must not block.
struct CPUSlotPreemptionCallbacks
{
    std::function<void(size_t slot_id)> on_preempt;
    std::function<void(size_t slot_id)> on_resume;
    std::function<void()> on_grant;
};

/// Allocates CPU slots for `num_threads` threads of the current query: from the workload scheduler if a CPU resource
/// is defined (`CREATE RESOURCE ... (MASTER THREAD | WORKER THREAD)`), from `ConcurrencyControl` otherwise.
/// The first slot, taken with `acquire`, is the one of the master thread, the others are taken with `tryAcquire`.
///
/// `lazy_allocation`: request only the slot of the master thread, the others are requested with `setMax`.
///
/// `blocking`: whether a thread may wait for a slot of the workload scheduler (`ConcurrencyControl` never makes it wait).
/// If true, the master thread waits in `renew` while it is preempted, with no time limit, and a preempted worker thread
/// waits in `renew` for `cpu_slot_preemption_timeout_ms`.
/// If false, `renew` of a preempted worker thread returns false at once. The master thread must not call `renew` then:
/// it would still wait. `acquire` never waits.
SlotAllocationPtr allocateCPUSlots(size_t num_threads, bool lazy_allocation, bool blocking, CPUSlotPreemptionCallbacks callbacks = {});

}
