#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/Updates/RoundUpdates.h>
#include <Processors/Executors/Runtime/V2/Pipeline/Updates/UpdateInbox.h>
#include <Processors/IProcessor.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <mutex>
#include <optional>
#include <string>

namespace DB
{

namespace Runtime::V2
{

struct ExecutingProcessor
{
    enum class Status : UInt8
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

    void setProcessor(IProcessor & processor_);
    std::unique_lock<Wyrd::Mutex> lockRound();

    IProcessor * processor = nullptr;
    Processors::iterator position;
    Wyrd::Mutex round_mutex;
    Wyrd::Atomic<Status> status = Status::Idle;
    RoundUpdates round_updates;
    UpdateInbox incoming_updates;
    std::optional<IProcessor::Status> last_status;
};

}

}
