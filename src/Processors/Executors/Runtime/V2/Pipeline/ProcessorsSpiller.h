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

class ProcessorsSpiller
{
public:
    ProcessorsSpiller(const ExecutionOptions & options_, const Processors & processors);

    /// Pipeline
    void finish();
    void addProcessors(const Processors & processors);
    void removeProcessors(const VectorWithMemoryTracking<IProcessor *> & finished);

    /// Processors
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
