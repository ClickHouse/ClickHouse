#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <span>

namespace DB
{

namespace Runtime::V2
{

class AsyncReadyQueue
{
public:
    AsyncReadyQueue();

    void pushMany(std::span<ExecutingProcessor * const> many);
    size_t popMany(std::span<ExecutingProcessor *> out, size_t sharers);
    size_t size() const;

private:
    Wyrd::Mutex mutex;
    VectorWithMemoryTracking<ExecutingProcessor *> entries;
    Wyrd::Atomic<size_t> count = 0;
};

}

}
