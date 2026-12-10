#pragma once

#include <Common/ISlotControl.h>
#include <Common/MemoryTracker.h>
#include <Common/Scheduler/MemoryReservation.h>

namespace DB
{

namespace Runtime::V2
{

class WorkerSlot
{
public:
    WorkerSlot(AcquiredSlotPtr slot_, MemoryReservation * memory_reservation_, MemoryTracker * memory_tracker_);

    bool keepRunning();

private:
    AcquiredSlotPtr slot;

    /// Lease workloads
    ISlotLease * lease;
    UInt64 last_check_ns = 0;

    /// Memory synchronization
    MemoryReservation * memory_reservation;
    MemoryTracker * memory_tracker;
};

}

}
