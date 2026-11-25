#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/ISlotControl.h>

namespace DB
{

namespace
{
    /// The CPU slot (a lease) that the current thread runs on, or nullptr.
    thread_local ISlotLease * current_cpu_slot = nullptr;
    /// Number of active CPULeaseParkGuard scopes on this thread (for nesting).
    thread_local size_t cpu_park_depth = 0;
}

ISlotLease * getCurrentCPUSlot()
{
    return current_cpu_slot;
}

void setCurrentCPUSlot(ISlotLease * lease)
{
    current_cpu_slot = lease;
}

CPULeaseParkGuard::CPULeaseParkGuard()
    : lease(current_cpu_slot && current_cpu_slot->isParkingEnabled() ? current_cpu_slot : nullptr)
    , parked(false)
{
    if (lease)
    {
        // Only the outermost guard parks, and it unparks only if `park` succeeded
        if (cpu_park_depth == 0)
            parked = lease->park();
        ++cpu_park_depth;
    }
}

CPULeaseParkGuard::~CPULeaseParkGuard()
{
    if (lease)
    {
        --cpu_park_depth;
        if (parked)
            lease->unpark();
    }
}

}
