#include <Processors/Executors/Runtime/V2/Engine/WorkerSlot.h>

namespace DB
{

namespace Runtime::V2
{

static constexpr UInt64 check_period_ns = 1'000'000;

WorkerSlot::WorkerSlot(AcquiredSlotPtr slot_, MemoryReservation * memory_reservation_, MemoryTracker * memory_tracker_)
    : slot(std::move(slot_))
    , timer(check_period_ns)
    , lease(dynamic_cast<ISlotLease *>(slot.get()))
    , memory_reservation(memory_reservation_)
    , memory_tracker(memory_tracker_)
{
    if (lease)
        lease->startConsumption();
}

bool WorkerSlot::shouldStop()
{
    if (!lease && !memory_reservation)
        return false;

    if (!timer.checkAndRestart())
        return false;

    if (lease && !lease->renew())
        return true;

    if (memory_reservation && memory_tracker)
        memory_reservation->syncWithMemoryTracker(memory_tracker);

    return false;
}

}

}
