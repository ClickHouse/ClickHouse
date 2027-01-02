#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/Updates/RoundUpdates.h>
#include <Processors/Executors/Runtime/V2/Pipeline/Updates/UpdateInbox.h>
#include <Processors/IProcessor.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <optional>

namespace DB
{

namespace Runtime::V2
{

/// The execution state of one processor of the pipeline.
struct ExecutingProcessor
{
    enum class Stage : UInt8
    {
        Idle,
        Prepare,
        Work,
        Spill,
        Async,
        AsyncReady,
        UpdatePipeline,
        Finished,
    };

    /// The processor and its place in the pipeline.
    IProcessor * processor = nullptr;
    Processors::iterator position;

    /// The next step of the processor and the lock of the prepare round that chooses it.
    Wyrd::Mutex round_mutex;
    Wyrd::Atomic<Stage> stage = Stage::Idle;
    std::optional<IProcessor::Status> last_status;

    /// Port changes to pass between the processor and its neighbours.
    RoundUpdates round_updates;
    UpdateInbox incoming_updates;
};

}

}
