#include <Processors/Executors/Runtime/V2/Engine/WorkerSlot.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Stopwatch.h>

namespace DB
{

namespace Runtime::V2
{

static constexpr UInt64 check_period_ns = 1'000'000;

WorkerSlot::WorkerSlot(AcquiredSlotPtr slot_, MemoryReservation * memory_reservation_, MemoryTracker * memory_tracker_)
    : slot(std::move(slot_))
    , lease(dynamic_cast<ISlotLease *>(slot.get()))
    , memory_reservation(memory_reservation_)
    , memory_tracker(memory_tracker_)
{
    if (lease)
        lease->startConsumption();
}

bool WorkerSlot::keepRunning()
{
    if (!lease && !memory_reservation)
        return true;

    const UInt64 now_ns = clock_gettime_ns();
    if (now_ns - last_check_ns < check_period_ns)
        return true;
    last_check_ns = now_ns;

    if (lease && !lease->renew())
        return false;

    if (memory_reservation && memory_tracker)
        memory_reservation->syncWithMemoryTracker(memory_tracker);

    return true;
}

}

}
