#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingPipeline.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsSpiller.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Wyrd/Facade/Atomic.h>

#include <span>

namespace DB
{

namespace Runtime::V2
{

class WorkersCoordinator;

/// Subscribes for spill requests of the memory reservation and turns them into spill tasks of the processors that wait.
class SpillRequests final : public ISpillRequestListener
{
    void notifySpillRequested() override;

public:
    SpillRequests(MemoryReservation * reservation_, WorkersCoordinator & coordinator_, ExecutingPipeline & pipeline_, ProcessorsSpiller & spiller_);
    ~SpillRequests() override;

    void startListening();
    void stopListening();

    size_t takeSpillable(std::span<ExecutingProcessor *> out);
    [[nodiscard]] bool hasSpillable() const;

private:
    MemoryReservation * reservation;
    WorkersCoordinator & coordinator;
    ExecutingPipeline & pipeline;
    PipelineAccessor & accessor;
    ProcessorsSpiller & spiller;
    Wyrd::Atomic<bool> has_spillable = false;
};

}

}
