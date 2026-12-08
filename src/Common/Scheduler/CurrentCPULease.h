#pragma once

namespace DB
{

class ISlotLease;

}


namespace DB
{

/// The CPU slot (a lease) that the current thread runs on, published by `WorkloadResources` in the pipeline executor.
/// `CPULeaseParkGuard` parks it deep in a processor's `work` or in the executor's idle wait, and a pipeline executor
/// started on this thread runs on it instead of taking a CPU slot of its own.

ISlotLease * getCurrentCPUSlot();
void setCurrentCPUSlot(ISlotLease * lease);

/// RAII: parks the current thread's CPU lease (if any, and if it can be parked) for a non-CPU wait
/// and unparks it on scope exit. Nesting-safe: only the outermost guard parks.
class CPULeaseParkGuard
{
public:
    CPULeaseParkGuard();
    ~CPULeaseParkGuard();
    CPULeaseParkGuard(const CPULeaseParkGuard &) = delete;
    CPULeaseParkGuard & operator=(const CPULeaseParkGuard &) = delete;

private:
    ISlotLease * const lease; /// The lease captured at construction (paired park/unpark target).
    bool parked; /// true iff this guard is the outermost one that actually parked.
};

}
