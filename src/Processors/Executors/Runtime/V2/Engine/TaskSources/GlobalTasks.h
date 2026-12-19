#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Common/DevectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <span>

namespace DB
{

namespace Runtime::V2
{

/// Processors ready for their next step that any worker may take.
class GlobalTasks
{
public:
    explicit GlobalTasks(size_t capacity);

    void pushMany(std::span<ExecutingProcessor * const> tasks);
    size_t popMany(std::span<ExecutingProcessor *> out, size_t sharers);
    [[nodiscard]] size_t size() const;

private:
    Wyrd::Mutex mutex;
    DevectorWithMemoryTracking<ExecutingProcessor *> entries;
    Wyrd::Atomic<size_t> count = 0;
};

}

}
