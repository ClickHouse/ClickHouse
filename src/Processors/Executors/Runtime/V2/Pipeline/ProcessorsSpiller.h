#pragma once

#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <Processors/IProcessor.h>
#include <Processors/ISpillable.h>
#include <Common/MemoryTracker.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Mutex.h>

namespace DB
{

namespace Runtime::V2
{

/// Makes processors spill their data when the query has to free memory.
class ProcessorsSpiller
{
public:
    ProcessorsSpiller(const ExecutionOptions & options_, const Processors & processors);

    /// Pipeline
    void registerProcessors(const Processors & processors);
    void unregisterProcessors(const VectorWithMemoryTracking<IProcessor *> & finished);
    void unregisterAll();
    VectorWithMemoryTracking<IProcessor *> findCandidates();

    /// Processors
    void updateReclaimable(IProcessor & processor) const;
    [[nodiscard]] bool shouldSpill(IProcessor & processor) const;
    void spill(IProcessor & processor) const;

private:
    MemoryReservation * reservation;
    MemoryTracker * const memory_tracker;

    Wyrd::Mutex mutex;
    UnorderedMapWithMemoryTracking<IProcessor *, VectorWithMemoryTracking<ISpillable *>> registered;
};

}

}
