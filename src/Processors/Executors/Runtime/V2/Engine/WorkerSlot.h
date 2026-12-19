#pragma once

#include <Processors/Executors/Runtime/V2/Engine/PeriodicTimer.h>
#include <Common/ISlotControl.h>
#include <Common/MemoryTracker.h>
#include <Common/Scheduler/MemoryReservation.h>

namespace DB
{

namespace Runtime::V2
{

/// The CPU slot of a running worker; tells the worker when to stop and give the slot back.
class WorkerSlot
{
public:
    WorkerSlot(AcquiredSlotPtr slot_, MemoryReservation * memory_reservation_, MemoryTracker * memory_tracker_);

    bool shouldStop();

private:
    AcquiredSlotPtr slot;
    PeriodicTimer timer;

    /// Lease workloads
    ISlotLease * lease;

    /// Memory synchronization
    MemoryReservation * memory_reservation;
    MemoryTracker * memory_tracker;
};

}

}
