#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsSpiller.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <mutex>
#include <ranges>

namespace ProfileEvents
{
    extern const Event MemoryReservationSpilledBytes;
    extern const Event MemoryReservationSpillingMicroseconds;
}

namespace DB
{

namespace Runtime::V2
{

ProcessorsSpiller::ProcessorsSpiller(const ExecutionOptions & options_, const Processors & processors)
    : reservation(options_.memory_reservation)
    , memory_tracker(options_.memory_tracker)
{
    Wyrd::setName(mutex, "spiller.mutex");
    registerProcessors(processors);
}

void ProcessorsSpiller::registerProcessors(const Processors & processors)
{
    if (!reservation)
        return;

    std::lock_guard lock(mutex);
    for (const auto & processor : processors)
    {
        const auto spillables = processor->getSpillables();
        if (spillables.empty())
            continue;

        registered.emplace(processor.get(), VectorWithMemoryTracking<ISpillable *>(spillables.begin(), spillables.end()));
        for (const auto * spillable : spillables)
            reservation->registerSpillable(spillable);
    }
}

void ProcessorsSpiller::unregisterProcessors(const VectorWithMemoryTracking<IProcessor *> & finished)
{
    if (!reservation || finished.empty())
        return;

    std::lock_guard lock(mutex);
    for (auto * processor : finished)
    {
        auto it = registered.find(processor);
        if (it == registered.end())
            continue;

        for (const auto * spillable : it->second)
            reservation->unregisterSpillable(spillable, processor);

        registered.erase(it);
    }
}

void ProcessorsSpiller::unregisterAll()
{
    unregisterProcessors(registered | std::views::keys | std::ranges::to<VectorWithMemoryTracking<IProcessor *>>());
    reservation = nullptr;
}

VectorWithMemoryTracking<IProcessor *> ProcessorsSpiller::findCandidates()
{
    VectorWithMemoryTracking<IProcessor *> candidates;
    if (!reservation)
        return candidates;

    std::lock_guard lock(mutex);
    for (auto * processor : registered | std::views::keys)
        if (shouldSpill(*processor))
            candidates.push_back(processor);

    return candidates;
}

void ProcessorsSpiller::updateReclaimable(IProcessor & processor) const
{
    if (!reservation)
        return;

    for (const auto * spillable : processor.getSpillables())
        reservation->updateReclaimable(spillable);
}

bool ProcessorsSpiller::shouldSpill(IProcessor & processor) const
{
    if (!reservation)
        return false;

    return std::ranges::any_of(processor.getSpillables(), [&](const ISpillable * spillable)
    {
        return reservation->getSpillCandidateBytes(spillable) > 0;
    });
}

void ProcessorsSpiller::spill(IProcessor & processor) const
{
    if (!reservation)
        return;

    for (auto * spillable : processor.getSpillables())
    {
        const auto spillable_bytes = reservation->updateReclaimable(spillable);
        const auto claimed_bytes = reservation->takeSpillRequest(spillable, spillable_bytes);
        if (claimed_bytes == 0)
            continue;

        const auto & logger = getLogger("Scheduler");
        const auto bytes_to_spill = std::max(claimed_bytes, reservation->getMinBytesToSpill());
        LOG_TRACE(logger, "Spilling {}, of {} (tracked {}, claimed {})",
            formatReadableSizeWithBinarySuffix(bytes_to_spill),
            formatReadableSizeWithBinarySuffix(spillable_bytes),
            formatReadableSizeWithBinarySuffix(memory_tracker->get()),
            formatReadableSizeWithBinarySuffix(claimed_bytes));

        Stopwatch watch;
        size_t spilled_bytes = 0;
        try
        {
            spilled_bytes = spillable->spill(bytes_to_spill);
            reservation->syncWithMemoryTracker(memory_tracker);
        }
        catch (...)
        {
            reservation->cancelSpill(spillable, claimed_bytes);
            throw;
        }

        const auto remaining_bytes = reservation->finishSpill(spillable, claimed_bytes);
        LOG_TRACE(logger, "Spilled {}, remaining {}, tracked {} (took {} ms)",
            formatReadableSizeWithBinarySuffix(spilled_bytes),
            formatReadableSizeWithBinarySuffix(remaining_bytes),
            formatReadableSizeWithBinarySuffix(memory_tracker->get()),
            watch.elapsedMilliseconds());

        ProfileEvents::increment(ProfileEvents::MemoryReservationSpilledBytes, spilled_bytes);
        ProfileEvents::increment(ProfileEvents::MemoryReservationSpillingMicroseconds, watch.elapsedMicroseconds());
    }
}

}

}
