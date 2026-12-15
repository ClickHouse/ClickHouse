#include <Processors/Executors/Runtime/V2/Engine/TaskSources/SpillRequests.h>
#include <Processors/Executors/Runtime/V2/Engine/WorkersCoordinator.h>

#include <mutex>

namespace DB
{

namespace Runtime::V2
{

void SpillRequests::notifySpillRequested()
{
    has_spillable.store(true);
    coordinator.wakeOne();
}

SpillRequests::SpillRequests(MemoryReservation * reservation_, WorkersCoordinator & coordinator_, ExecutingPipeline & pipeline_, ProcessorsSpiller & spiller_)
    : reservation(reservation_)
    , coordinator(coordinator_)
    , pipeline(pipeline_)
    , accessor(pipeline.createAccessor())
    , spiller(spiller_)
{
    Wyrd::setName(has_spillable, "spill_requests.has_spillable");
}

SpillRequests::~SpillRequests()
{
    stopListening();
}

void SpillRequests::startListening()
{
    if (reservation)
        reservation->addSpillListener(*this);
}

void SpillRequests::stopListening()
{
    if (!reservation)
        return;

    reservation->removeSpillListener(*this);
    reservation = nullptr;
}

size_t SpillRequests::takeSpillable(std::span<ExecutingProcessor *> out)
{
    if (!has_spillable.exchange(false))
        return 0;

    const std::unique_lock pipeline_lock(accessor);

    size_t taken = 0;
    for (auto * candidate : spiller.findCandidates())
    {
        ExecutingProcessor & owner = pipeline.getRecord(*candidate);
        if (owner.stage.load() != ExecutingProcessor::Stage::Idle)
            continue;

        if (taken == out.size())
        {
            has_spillable.store(true);
            break;
        }

        owner.stage.store(ExecutingProcessor::Stage::Spill);
        out[taken] = &owner;
        taken += 1;
    }

    return taken;
}

bool SpillRequests::hasSpillable() const
{
    return has_spillable.load();
}

}

}
