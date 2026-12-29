#pragma once

#include <mutex>

#include <base/defines.h>
#include <Common/ISlotControl.h>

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

/// `std::lock_guard` that parks the current thread's CPU lease while it waits for a mutex that is taken.
class TSA_SCOPED_LOCKABLE CPULeaseParkingLockGuard
{
public:
    explicit CPULeaseParkingLockGuard(std::mutex & mutex_) TSA_ACQUIRE(mutex_)
        : mutex(mutex_)
    {
        if (mutex_.try_lock())
            return;

        CPULeaseParkGuard cpu_park;
        mutex_.lock();
    }

    ~CPULeaseParkingLockGuard() TSA_RELEASE() { mutex.unlock(); }

    CPULeaseParkingLockGuard(const CPULeaseParkingLockGuard &) = delete;
    CPULeaseParkingLockGuard & operator=(const CPULeaseParkingLockGuard &) = delete;

private:
    std::mutex & mutex;
};

}
