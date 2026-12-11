#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Common/VectorWithMemoryTracking.h>

#include <array>

namespace DB
{

namespace Runtime::V2
{

class ExecutionStrategy
{
    void remember(ExecutingProcessor & processor);
    [[nodiscard]] bool isWarm(const ExecutingProcessor & processor) const;

public:
    enum class Origin : UInt8
    {
        Picked,
        Upstream,
        Downstream,
    };

    void startRun(ExecutingProcessor & picked_);
    void addRunnable(ExecutingProcessor & processor, Origin origin);
    void chooseRunOrder(VectorWithMemoryTracking<ExecutingProcessor *> & runnable);

private:
    ExecutingProcessor * picked = nullptr;
    bool picked_is_source = false;
    bool picked_is_runnable = false;
    std::array<const ExecutingProcessor *, 4> recent{};

    VectorWithMemoryTracking<ExecutingProcessor *> upstream;
    VectorWithMemoryTracking<ExecutingProcessor *> downstream;
    VectorWithMemoryTracking<ExecutingProcessor *> warm;
};

}

}
